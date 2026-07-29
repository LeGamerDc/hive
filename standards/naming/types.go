// Package naming 提供基于 etcd 的服务注册与发现。
//
// 两个入口互相独立：NewEtcdRegistry 得到 RegistryI，把一个 Entry 挂在 etcd 租约上持续续期；
// NewEtcdDiscovery 得到 DiscoveryI，watch 某个前缀并把该前缀下的全部 Entry 投递给使用方。
// 两者都是泛型的，调用方直接拿到自己的具体类型，不需要类型断言。设计取舍见 README.md。
//
// # 自定义 Entry
//
// 使用方只需实现 Entry 接口，本包不规定 value 的编码方式：
//
//	type ServiceEntry struct {
//	    key  string
//	    addr string
//	    meta map[string]string
//	}
//
//	func (e *ServiceEntry) RegisterKey() string { return e.key }
//
//	func (e *ServiceEntry) RegisterValue() string {
//	    data, _ := json.Marshal(map[string]any{"addr": e.addr, "meta": e.meta})
//	    return string(data)
//	}
//
// 注册与发现用同一个类型参数，Discovery 侧再提供反向的 Unmarshaller：
//
//	registry := naming.NewEtcdRegistry[*ServiceEntry](cli)
//	discovery := naming.NewEtcdDiscovery[*ServiceEntry](cli, prefix,
//	    func(k, v string) *ServiceEntry {
//	        var d struct {
//	            Addr string            `json:"addr"`
//	            Meta map[string]string `json:"meta"`
//	        }
//	        if err := json.Unmarshal([]byte(v), &d); err != nil {
//	            return nil // 返回 nil（或类型零值）表示丢弃这一条
//	        }
//	        return &ServiceEntry{key: k, addr: d.Addr, meta: d.Meta}
//	    })
//
// # 服务发现
//
// Watch 先返回当前快照，随后每次变化从 channel 收到一份**全量**列表；channel 关闭表示
// watch 已永久结束，此时读 Err() 得到原因（主动 Stop 或 ctx 取消时为 nil）：
//
//	entries, updates, err := discovery.Watch(ctx)
//	if err != nil {
//	    return err
//	}
//	use(entries)
//	for all := range updates { // 每次都是完整列表，直接整体替换即可
//	    use(all)
//	}
//	if err := discovery.Err(); err != nil {
//	    log.Printf("discovery stopped: %v", err)
//	}
//
// 一个实例只能 Watch 一次；需要多处独立监听同一前缀时用 Copy()。
//
// # 服务注册
//
// Register 成功即表示 key 已写入 etcd 并开始续期；失败原因中最需要区分的是
// ErrAlreadyRegistered——key 被别的进程占着，重试无益：
//
//	reg, err := registry.Register(ctx, entry,
//	    naming.WithTTL(10),
//	    naming.WithRetry(naming.RegisterRetryPolicy{
//	        Backoff:     naming.DefaultRegisterBackoff,
//	        MaxAttempts: 5,
//	    }))
//	if err != nil {
//	    if errors.Is(err, naming.ErrAlreadyRegistered) { ... }
//	    return err
//	}
//	defer reg.Stop()
//
//	<-reg.Done()          // 注册永久结束
//	if err := reg.Err(); err != nil { ... }
//
// 注册信息变化时用 Update 覆盖（key 必须不变）。三种返回需要分别对待：
//
//	switch err := reg.Update(newEntry); {
//	case err == nil:                                  // 已写入 etcd
//	case errors.Is(err, naming.ErrRetrying):          // 已记在内存，重注册后自动同步，通常可忽略
//	case errors.Is(err, naming.ErrRegistrationStopped): // 注册已结束，不会再同步
//	default:                                          // etcd 写入失败
//	}
//
// # 可观测性
//
// 指标在 init 时通过 promauto 注册到默认 registry，使用方无需配置；
// 清单见仓库根 README.md 的「可观测性」一节。
package naming

import "time"

const (
	// defaultEtcdRequestTimeout 限制 Get、Put、Txn、Grant 等短请求的最长执行时间。
	defaultEtcdRequestTimeout = 5 * time.Second
	// defaultEtcdCleanupTimeout 限制 Revoke 等尽力而为的资源清理请求。
	defaultEtcdCleanupTimeout = 3 * time.Second
)

// Entry 表示一个服务条目，是本包唯一要求使用方实现的接口。
//
// 两个方法都应当是纯函数式的：同一时刻多次调用返回相同结果，且可被任意 goroutine 调用
// （keepalive 重注册会在后台 goroutine 里调用 RegisterValue）。
type Entry interface {
	// RegisterKey 返回 etcd key，注册后不可改变：Registration 与 key 一对一绑定，
	// Update 传入的 Entry 若 key 不同会返回 ErrKeyMismatch。
	RegisterKey() string
	// RegisterValue 返回写入 etcd 的 value，编码方式由使用方决定（常见为 JSON）。
	RegisterValue() string
}
