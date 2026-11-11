package core

// ActivityKind 回调的种类，仅用于诊断。
type ActivityKind uint32

const (
	ActivityNone    ActivityKind = iota // 没有活动标签
	ActivityRPC                         // 普通 RPC
	ActivityCast                        // 异步 RPC
	ActivityStream                      // stream 回调
	ActivityRefresh                     // 分布式锁续约
)

// String 返回诊断日志使用的种类名称。
func (k ActivityKind) String() string {
	switch k {
	case ActivityRPC:
		return "rpc"
	case ActivityCast:
		return "cast"
	case ActivityStream:
		return "stream"
	case ActivityRefresh:
		return "refresh"
	default:
		return ""
	}
}

// Activity 描述对象正在执行的回调。零值表示没有标签。
// RPC / cast 的 Name 是方法全名；stream 的 Name 是 connect、handle 或 disconnect，
// handle 的 Arg 是 api 号；refresh 不需要名称和参数。
// 字段组合在并发读取时允许不精确，不得据此作生命周期决策。
type Activity struct {
	Kind ActivityKind
	Name string
	Arg  int32
}
