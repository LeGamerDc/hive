package worker3

import (
	"fmt"
	"math"
	"time"

	"github.com/legamerdc/hive/core"
)

const (
	fifoRetain        = 64
	sweepInterval     = 10 * time.Second
	stopCheckInterval = 500 * time.Millisecond
	inboxSize         = 16
)

// Config 是管理器的可调参数。New 以 Defaults() 为起点，依次调用传入的覆盖函数，
// 因此只需写出想修改的字段：
//
//	worker3.New(factory, func(c *worker3.Config) {
//	    c.TickDuration = time.Minute
//	    c.DestroyConcurrency = 16
//	})
//
// 覆盖函数修改的是 New 内部的副本，New 返回后不再读取。字段取值超出说明中的范围时 New panic。
type Config struct {
	// QueueSize 是每个对象排队的业务任务（Dispatch / TryDispatch）上限，满时返回 core.ErrObjectBusy；
	// IterateShard 的维护任务不计入。默认 1024，取值 [1, math.MaxInt32]。
	QueueSize int
	// HashMax 是对象表的分桶数，也是 Tick 与卡死探测在一个周期内的分片数。默认 377，必须 > 0。
	HashMax int
	// TickDuration 是一轮 Tick 的周期，每个对象每轮 Tick 一次，分散在整个周期内。默认 0，<= 0 关闭 Tick。
	TickDuration time.Duration
	// BeginDestroyTimeout 是 halting 的最长时长：BeginDestroy 返回的 channel 关闭或超过此时长后封口。
	// 它不打断 BeginDestroy 调用本身。默认 3s，必须 > 0。
	BeginDestroyTimeout time.Duration
	// DestroyConcurrency 是同时处于 Destroy 中的对象数上限；Kill 的 Destroy 不占名额。默认 64，必须 > 0。
	DestroyConcurrency int
	// StuckThreshold：同一个步骤持续执行超过它时记指标并打 Warn 日志，不做其他处理。默认 30s，<= 0 关闭探测。
	StuckThreshold time.Duration
	// StopStallTimeout：WaitStop 连续这么久没有对象完成销毁就带着剩余对象返回。
	// 默认 0，<= 0 表示 BeginDestroyTimeout + 10s。
	StopStallTimeout time.Duration
	// StopWaitMax 是 WaitStop 的总时长上限。默认 0，<= 0 不限。
	StopWaitMax time.Duration
	// EvictDuration 是空闲淘汰的扫描周期。默认 0，<= 0 关闭淘汰；
	// 开启后还需要 EvictMaxObjects 或 EvictMaxIdleTime 至少一个 > 0。
	EvictDuration time.Duration
	// EvictMaxObjects 是对象数的软上限：超出时按空闲时长从长到短淘汰空闲对象。默认 0，<= 0 不限。
	EvictMaxObjects int
	// EvictMaxIdleTime：空闲超过它的对象被淘汰。默认 0，<= 0 不限。
	EvictMaxIdleTime time.Duration
	// EvictBatch 是单次扫描最多淘汰的对象数。默认 64，必须 > 0。
	EvictBatch int
	// InitBackoff 是 Init 失败后的退避策略，参数是 key、含本次在内的连续失败次数与本次错误，
	// 返回退避时长；返回 <= 0 不退避但仍计数。默认 nil：不退避也不计数。
	// 策略在锁外执行，可被不同 key 并发调用，必须快速返回。
	InitBackoff func(key core.ObjectKey, failures int, err error) time.Duration
	// InitFailureWindow：退避结束后连续失败次数继续保留的时长，窗口内再次失败则次数累加，过后清零。
	// 默认 1m，必须 > 0。
	InitFailureWindow time.Duration
}

// Defaults 返回默认配置，即 New 在应用覆盖函数之前的起点。
func Defaults() Config {
	return Config{
		QueueSize:           1024,
		HashMax:             377,
		BeginDestroyTimeout: 3 * time.Second,
		DestroyConcurrency:  64,
		StuckThreshold:      30 * time.Second,
		EvictBatch:          64,
		InitFailureWindow:   time.Minute,
	}
}

// buildConfig 从默认值出发应用覆盖函数，校验后补全派生值。
func buildConfig(overrides []func(*Config)) Config {
	c := Defaults()
	for _, override := range overrides {
		if override != nil {
			override(&c)
		}
	}
	positive := func(name string, ok bool) {
		if !ok {
			panic(fmt.Sprintf("worker3: Config.%s must be positive", name))
		}
	}
	positive("QueueSize", c.QueueSize > 0)
	positive("HashMax", c.HashMax > 0)
	positive("BeginDestroyTimeout", c.BeginDestroyTimeout > 0)
	positive("DestroyConcurrency", c.DestroyConcurrency > 0)
	positive("EvictBatch", c.EvictBatch > 0)
	positive("InitFailureWindow", c.InitFailureWindow > 0)
	if c.QueueSize > math.MaxInt32 {
		panic("worker3: Config.QueueSize exceeds math.MaxInt32")
	}
	if c.StopStallTimeout <= 0 {
		c.StopStallTimeout = c.BeginDestroyTimeout + 10*time.Second
	}
	// internal/ticker 会除以 duration/shards；过小的正周期至少取每片 1ns。
	if c.TickDuration > 0 {
		c.TickDuration = max(c.TickDuration, time.Duration(c.HashMax))
	}
	if c.StuckThreshold > 0 {
		c.StuckThreshold = max(c.StuckThreshold, time.Duration(c.HashMax))
	}
	return c
}
