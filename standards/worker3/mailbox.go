package worker3

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/internal/fifo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// phase 是对象的生命周期阶段，只前进不后退。Init 失败从 initializing 直接到 finished；
// Kill 从任一已发布的阶段直接到 destroying。
type phase uint8

const (
	initializing phase = iota // 工厂与 Init 执行中，mo 尚未发布
	running                   // 正常执行任务与 Tick
	halting                   // 已调用 BeginDestroy，等它返回的 done 或 BeginDestroyTimeout；继续执行队列中的任务
	sealing                   // 入口已封口，排空队列中剩余的任务
	bypassWait                // 队列已空，等在途的 TryExecute 返回
	awaitPermit               // 等 Destroy 名额（Manager.destroySem）
	destroying                // Destroy 执行中（正常关闭或 Kill）
	finished                  // 已销毁或 Init 失败；终态
)

// execution 描述 worker goroutine 此刻在做什么，决定 Kill 能否在调用方 goroutine 上接手。
type execution uint8

const (
	idle      execution = iota // 不在外部回调中（在 next 里、park 或等 Destroy 名额）：Kill 只登记标志并唤醒 worker
	stealable                  // 在可被接手的回调中（任务、Tick、等 bypass）：Kill 直接在调用方 goroutine 上销毁
	pinned                     // 在不可接手的回调中（Init、BeginDestroy、Destroy）：Kill 只登记标志，回调返回后由 worker 处理
	stolen                     // 已被 Kill 接手，终态；原 worker 回到 next 时立即静默退出
)

// intake 是入口状态，决定 enqueue 接受哪些任务。
type intake uint8

const (
	open    intake = iota // 全部接受；业务任务受 QueueSize 限制
	closing               // halting 期间：Dispatch 返回 ErrHalting，TryDispatch 与 IterateShard 仍入队
	sealed                // 全部拒绝：Dispatch 返回 sealErr，TryDispatch 与 IterateShard 返回 ErrObjectNotExist
)

// entry 是队列中的一项。business 为 true 表示业务任务（Dispatch / TryDispatch），计入 biz 与 QueueSize；
// 为 false 表示维护任务（IterateShard），不计入容量。
type entry struct {
	task     core.Task
	business bool
}

// action 是 next 交给 run 循环的指令：next 在锁内决定下一步并更新状态，run 在锁外执行对应的外部调用。
// 每个 action 对应 run 中的一个 case。
type action uint8

const (
	exitAction   action = iota // 执行权已被 Kill 接手：run 立即返回，不再访问任何共享状态
	parkAction                 // 无事可做：等 notify；halting 时同时等 BeginDestroy 的 done 与超时
	taskAction                 // 执行 step.entry 中的任务（业务任务或维护任务）
	tickAction                 // 以 step.round 执行一次 Tick
	beginAction                // 已进入 halting：关闭 bypass 准入，调用 BeginDestroy，记下 done 与超时
	sealAction                 // halting 结束（done 或超时）且入口已封口：取消 BeginDestroy 的 context
	bypassAction               // 队列已排空：等在途的 TryExecute 返回；这段等待可被 Kill 接手
	permitAction               // 取 Destroy 名额并执行 Destroy；完成后 run 返回
	killAction                 // 处理已登记的 Kill：以 ErrObjectMoved 回调 step.queued，Destroy(ForceKill)；完成后 run 返回
)

// step 是 next 的返回值，只有与 action 对应的字段有意义。
type step struct {
	action action
	entry  entry             // taskAction：要执行的任务
	round  int64             // tickAction：Tick 的轮次
	queued fifo.Queue[entry] // killAction：从队列中取走、需要以错误回调的剩余任务
}

// mailbox 是全部 w.mu 字段与操作的唯一归属。Locked 方法只能在持锁时使用。
// mo 在 publish 后不可变：bypass.Begin 建立它与 bypass 读取者的同步。
// active 与 bizHint 是独立原子提示，不承担执行权交接。
type mailbox struct {
	mu sync.Mutex // 保护除 active、bizHint 以外的全部字段

	// 入口与队列。
	queue   fifo.Queue[entry] // 业务任务与维护任务共用的 FIFO
	biz     int               // queue 中业务任务的数量；与 QueueSize 比较实施容量限制
	intake  intake            // 入口状态
	sealErr error             // 封口后 Dispatch 返回的错误：Init 的错误、ErrHalting（正常关闭）或 ErrObjectMoved（Kill）

	// 控制面：合并标志，重复的请求只记一次，由 worker 在 next 中消费。
	closeSet bool             // 已登记关闭请求；只在 initializing / running 时置位
	reason   core.CloseReason // 第一个关闭请求的原因，最终传给 Destroy
	kill     bool             // 已登记 Kill；next、parkForPermit、commitPermit 都优先处理它
	tickSet  bool             // 有待执行的 Tick；只在 running 时置位，进入 halting 或封口时清除
	round    int64            // 待执行 Tick 的轮次；合并多次请求时取最大值

	// 执行状态。
	exec    execution           // worker goroutine 此刻在做什么，决定 Kill 能否接手
	execSeq uint64              // 每开始一个步骤（startLocked）加一；卡死探测据此区分「同一步骤持续执行」与「换了新步骤」
	state   phase               // 生命周期阶段
	parked  bool                // worker 已经或即将阻塞在 notify 上；唤醒方看到 true 时清除它并发送 notify（wakeLocked）
	mo      core.ManagedObjectI // Init 成功后由 publish 写入，之后不变
	kind    string              // 当前步骤的标签（init、task、maintenance、tick、begin_destroy、bypass_wait、destroy），用于卡死日志与 metrics

	// 空闲淘汰，只由 manager 循环读写。
	idleSince time.Time // 最近一次在扫描中观察到 active 的时刻，即本段空闲的起点

	// 卡死探测，只由 manager 循环读写。
	probeSeq uint64    // 上次探测时看到的 execSeq
	probeAt  time.Time // 首次看到 probeSeq 对应步骤的时刻，作为该步骤的开始时间
	warned   bool      // 当前步骤是否已经告警过
	lastWarn time.Time // 最近一次告警的时刻；同一步骤每 5×StuckThreshold 至多再告警一次

	// 原子提示：不加锁读写，只用于快速判断，不承担执行权交接。
	active  atomic.Bool  // 自上次淘汰扫描以来有过业务活动（业务任务出队或完成、TryExecute）
	bizHint atomic.Int32 // biz 的无锁副本，供 enqueue 在加锁前快速拒绝满队列；入口离开 open 后固定为 -1
}

// 构造只在发布前初始化 mailbox，不调用工厂，也不启动 goroutine。
func newWorker(m *Manager, key core.ObjectKey, inherited int) *worker {
	w := &worker{manager: m, key: key, inherited: inherited, notify: make(chan struct{}, 1)}
	w.queue = fifo.New[entry](math.MaxInt, fifoRetain)
	w.state, w.exec, w.execSeq, w.kind = initializing, pinned, 1, "init"
	w.active.Store(true)
	return w
}

func (w *worker) enqueue(task core.Task, business, dispatch bool) error {
	if task == nil {
		return status.Error(codes.InvalidArgument, "worker3: nil task")
	}
	if business && w.bizHint.Load() >= int32(w.manager.config.QueueSize) { //nolint:gosec // normalize 限制为 int32。
		return core.ErrObjectBusy
	}
	w.mu.Lock()
	var err error
	switch {
	case w.intake == sealed:
		err = core.ErrObjectNotExist
		if dispatch {
			err = w.sealErr
		}
	case w.intake == closing && dispatch:
		err = core.ErrHalting
	case business && w.biz >= w.manager.config.QueueSize:
		err = core.ErrObjectBusy
	default:
		// fifo 的上限仅为机器可寻址范围；容量限制由 biz 单独实施。
		w.queue.Push(entry{task: task, business: business})
		if business {
			w.biz++
			w.updateHintLocked()
		}
	}
	wake := err == nil && w.wakeLocked()
	w.mu.Unlock()
	w.notifyIf(wake)
	return err
}

func (w *worker) markActive() {
	if !w.active.Load() {
		w.active.Store(true)
	}
}
func (w *worker) updateHintLocked() {
	if w.intake == open {
		w.bizHint.Store(int32(w.biz)) //nolint:gosec // biz <= QueueSize <= MaxInt32。
	}
}
func (w *worker) wakeLocked() bool {
	wake := w.parked
	w.parked = false
	return wake
}
func (w *worker) notifyIf(wake bool) {
	if !wake {
		return
	}
	if h := w.manager.hooks.beforeNotify; h != nil {
		h()
	}
	select {
	case w.notify <- struct{}{}:
	default:
	}
}
func (w *worker) closeLocked(reason core.CloseReason) bool {
	if w.state > running || w.closeSet {
		return false
	}
	w.closeSet, w.reason = true, reason
	return w.wakeLocked()
}
func (w *worker) requestClose(reason core.CloseReason) {
	w.mu.Lock()
	wake := w.closeLocked(reason)
	w.mu.Unlock()
	w.notifyIf(wake)
}
func (w *worker) requestTick(round int64) {
	w.mu.Lock()
	wake := false
	if w.state == running {
		if !w.tickSet || round > w.round {
			w.round = round
		}
		w.tickSet = true
		wake = w.wakeLocked()
	}
	w.mu.Unlock()
	w.notifyIf(wake)
}
func (w *worker) sealLocked(err error) {
	w.intake, w.sealErr = sealed, err
	w.bizHint.Store(-1)
	w.tickSet = false
}
func (w *worker) takeAllLocked() fifo.Queue[entry] {
	q := w.queue
	w.queue = fifo.New[entry](math.MaxInt, fifoRetain)
	w.biz = 0
	return q
}
func (w *worker) startLocked(exec execution, kind string) {
	w.exec, w.kind = exec, kind
	w.execSeq++
}
func (w *worker) publish(mo core.ManagedObjectI) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.mo, w.state, w.exec = mo, running, idle
	return !w.kill && !w.closeSet
}
func (w *worker) failInit(err error) (fifo.Queue[entry], bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sealLocked(err)
	w.state, w.exec = finished, idle
	return w.takeAllLocked(), w.kill || w.closeSet
}
func (w *worker) killLocked(stolenByCaller bool) fifo.Queue[entry] {
	w.kill = true
	w.state = destroying
	w.startLocked(pinned, "destroy")
	if stolenByCaller {
		w.exec = stolen
	}
	w.sealLocked(core.ErrObjectMoved)
	w.parked = false
	return w.takeAllLocked()
}
func (w *worker) requestKill() (fifo.Queue[entry], bool) {
	w.mu.Lock()
	if w.state >= destroying || w.exec == stolen {
		w.mu.Unlock()
		return fifo.Queue[entry]{}, false
	}
	if w.exec == stealable {
		q := w.killLocked(true)
		w.mu.Unlock()
		return q, true
	}
	w.kill = true
	wake := w.wakeLocked()
	w.mu.Unlock()
	w.notifyIf(wake)
	return fifo.Queue[entry]{}, false
}

// next 是 worker 的状态机。它在一个临界区内先完成上一步的交接（exec 回到 idle、记录活动），
// 再按优先级选出下一步并更新状态，返回给 run 在锁外执行。
// done、deadline 是 BeginDestroy 返回的 channel 与它的超时，只做非阻塞接收判断是否已结束；
// 不在锁内调用 context 的方法。
//
// 选择顺序，先命中的先返回：
//
//  1. exec == stolen：exitAction。执行权已被 Kill 拿走，必须第一个检查，之后不碰任何状态。
//  2. running 时把 mo.CloseRequested()（业务通过 CloseObject 请求的关闭）合并进 closeSet，不返回。
//  3. kill：killAction。进入 destroying，封口，取走剩余队列。
//  4. running && closeSet：beginAction。进入 halting，入口改为 closing，丢弃待执行的 Tick。
//  5. halting && (done || deadline)：sealAction。进入 sealing，以 ErrHalting 封口。
//  6. running && tickSet：tickAction。上一步也是 Tick 且队列非空时先让出给一个任务，避免连续 Tick 饿死任务。
//  7. 队列非空：taskAction。halting、sealing 期间同样执行，用于排空队列。
//  8. sealing（此时队列已空）：bypassAction。进入 bypassWait。
//  9. bypassWait（bypass 已等完）：permitAction。进入 awaitPermit，之后由 awaitDestroy 接管，不再回到 next。
//  10. 其余：parkAction。置 parked，等唤醒。
//
// 正常关闭的阶段推进（Kill 可从其中任一阶段直接跳到 destroying）：
//
//	running -> halting -> sealing -> bypassWait -> awaitPermit -> destroying -> finished
func (w *worker) next(previous step, done, deadline <-chan struct{}) step {
	w.mu.Lock()
	defer w.mu.Unlock()
	// 1. 被接手：原 worker 静默退出。
	if w.exec == stolen {
		return step{action: exitAction}
	}
	// 交接上一步：不再处于任何回调中，也不在 park。
	w.exec, w.parked = idle, false
	if previous.action == taskAction && previous.entry.business {
		w.markActive()
	}
	// 2. 业务在任务或 Tick 中请求的关闭；第一个关闭原因生效。
	if w.state == running {
		if reason, ok := w.mo.CloseRequested(); ok && !w.closeSet {
			w.closeSet, w.reason = true, reason
		}
	}
	// 3. Kill 优先于一切正常推进。
	if w.kill {
		return step{action: killAction, queued: w.killLocked(false)}
	}
	// 4. 开始关闭：此后 Dispatch 被拒，TryDispatch 仍可追加尾部任务。
	if w.state == running && w.closeSet {
		w.state, w.intake = halting, closing
		w.bizHint.Store(-1)
		w.tickSet = false
		w.startLocked(pinned, "begin_destroy")
		return step{action: beginAction}
	}
	// 5. BeginDestroy 完成或超时：封口，之后只排空已在队列中的任务。
	if w.state == halting && (channelDone(done) || channelDone(deadline)) {
		w.state = sealing
		w.sealLocked(core.ErrHalting)
		return step{action: sealAction}
	}
	// 6. Tick 与任务交替：连续两次 Tick 之间至少执行一个已排队的任务。
	if w.state == running && w.tickSet && (previous.action != tickAction || w.queue.Len() == 0) {
		w.tickSet = false
		w.startLocked(stealable, "tick")
		return step{action: tickAction, round: w.round}
	}
	// 7. 执行队首任务；业务任务出队时同步容量计数与提示。
	if e, ok := w.queue.Pop(); ok {
		kind := "maintenance"
		if e.business {
			w.biz--
			w.updateHintLocked()
			w.markActive()
			kind = "task"
		}
		w.startLocked(stealable, kind)
		return step{action: taskAction, entry: e}
	}
	// 8. 队列已排空：等在途 TryExecute。
	if w.state == sealing {
		// kill 检查与发布 stealable 同一个临界区，不能在两者间睡进 Wait。
		w.state = bypassWait
		w.startLocked(stealable, "bypass_wait")
		return step{action: bypassAction}
	}
	// 9. bypass 已等完：去取 Destroy 名额。
	if w.state == bypassWait {
		w.state = awaitPermit
		return step{action: permitAction}
	}
	// 10. 无事可做：parked 与上面的检查在同一临界区，唤醒方不会错过这次 park。
	w.parked = true
	return step{action: parkAction}
}

func channelDone(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (w *worker) parkForPermit() (fifo.Queue[entry], bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.parked = false
	if w.kill {
		return w.killLocked(false), false
	}
	w.parked = true
	return fifo.Queue[entry]{}, true
}
func (w *worker) commitPermit() (fifo.Queue[entry], bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.parked = false
	if w.kill {
		return w.killLocked(false), false
	}
	w.state = destroying
	w.startLocked(pinned, "destroy")
	return fifo.Queue[entry]{}, true
}
func (w *worker) finish() {
	w.mu.Lock()
	w.state = finished
	// stolen 永远是终态；醒来的原 worker 只依赖这一个哨兵。
	if w.exec != stolen {
		w.exec = idle
	}
	w.mu.Unlock()
}

func (w *worker) evictableLocked() bool {
	return w.state == running && w.exec == idle && w.biz == 0 && !w.kill && !w.closeSet
}
func (w *worker) evictionCandidate(now time.Time) (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active.Swap(false) {
		w.idleSince = now
	}
	return w.idleSince, w.evictableLocked()
}
func (w *worker) evict() bool {
	w.mu.Lock()
	yes := w.evictableLocked() && !w.active.Load()
	wake := false
	if yes {
		wake = w.closeLocked(core.IdleKick)
	}
	w.mu.Unlock()
	w.notifyIf(wake)
	return yes
}

type diagnostic struct {
	key     core.ObjectKey
	kind    string
	mo      core.ManagedObjectI
	elapsed time.Duration
	name    string
	arg     int32
	first   bool
}

func (w *worker) diagnosticLocked() diagnostic {
	d := diagnostic{key: w.key, kind: w.kind}
	if d.kind == "task" || d.kind == "maintenance" {
		d.mo = w.mo
	}
	if w.exec == idle {
		switch w.state {
		case halting:
			d.kind = "halting"
		case sealing:
			d.kind = "sealing"
		case awaitPermit:
			d.kind = "await_permit"
		default:
			d.kind = "idle"
		}
	}
	return d
}
func (w *worker) diagnostic() diagnostic {
	w.mu.Lock()
	d := w.diagnosticLocked()
	w.mu.Unlock()
	return d
}
func (w *worker) probe(now time.Time) (diagnostic, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.exec != pinned && w.exec != stealable {
		return diagnostic{}, false
	}
	if w.probeSeq != w.execSeq {
		w.probeSeq, w.probeAt, w.warned = w.execSeq, w.manager.clock(), false
		return diagnostic{}, false
	}
	elapsed := now.Sub(w.probeAt)
	if elapsed < w.manager.config.StuckThreshold {
		return diagnostic{}, false
	}
	if w.warned && now.Sub(w.lastWarn) < 5*w.manager.config.StuckThreshold {
		return diagnostic{}, false
	}
	d := w.diagnosticLocked()
	d.elapsed, d.first = elapsed, !w.warned
	w.warned, w.lastWarn = true, now
	return d, true
}
