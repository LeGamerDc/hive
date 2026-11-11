package core

import (
	"context"
	"fmt"
)

// ObjectKey 对象标识
type ObjectKey struct {
	Namespace string // 命名空间，用于隔离不同的业务场景，不得含冒号（:）
	RouteKey  string // 路由键，Balancer 根据该值确定路由到哪个节点
	ObjectKey string // 对象标识符，(Namespace, ObjectKey) 可唯一锁定一个对象
}

// String 返回 ObjectKey 的字符串表示
func (k ObjectKey) String() string {
	return fmt.Sprintf("%s/%s/%s", k.Namespace, k.RouteKey, k.ObjectKey)
}

// WorkerKey 返回用于 Worker 管理的 key
// 格式: namespace:objectKey
func (k ObjectKey) WorkerKey() string {
	return k.Namespace + ":" + k.ObjectKey
}

// WrapObject 包装的对象引用（只读）
// Task 回调中使用此接口访问对象
type WrapObject interface {
	// Key 返回对象标识
	Key() ObjectKey

	// Object 返回用户对象
	Object() ObjectI
}

// Task 任务函数
// obj: 包装后的对象引用，通过 obj.Object() 可获取用户对象
// err: 任务未执行的原因，如果为 nil 表示任务正常执行
// 以 err != nil 被调用时必须立即返回、不得阻塞；此时 obj 可能为 nil 或已销毁，
// 调用它的也可能不是 worker goroutine。
type Task func(obj WrapObject, err error)

// ManagedObjectFactory 创建 ManagedObject 的工厂接口
// 由 Dispatcher 实现并提供给 WorkerManager
type ManagedObjectFactory interface {
	// NewManagedObject 创建一个新的 ManagedObject
	NewManagedObject(key ObjectKey) ManagedObjectI
}

// ManagedObjectFactoryFunc 是一个函数类型，实现了 ManagedObjectFactory 接口
// 方便在测试和简单场景中使用函数作为工厂
type ManagedObjectFactoryFunc func(key ObjectKey) ManagedObjectI

// NewManagedObject 实现 ManagedObjectFactory 接口
func (f ManagedObjectFactoryFunc) NewManagedObject(key ObjectKey) ManagedObjectI {
	return f(key)
}

// ManagedObjectI 可管理的对象接口
// 封装了生命周期管理，由 Dispatcher 创建并提供给 WorkerManager
// Destroy 可能在另一个 goroutine 上与卡住的任务、在途的 bypass 并发调用（Kill），
// 实现必须自行同步会被这些路径同时触及的框架状态。
// Object() 在 Init 之后不可变，Destroy 不得清空它。
type ManagedObjectI interface {
	WrapObject

	// Init 初始化对象
	// 调用 ObjectManagerI.Occupy 完成唯一性协商并创建用户对象
	// 返回 nil 时，Object() 必须非 nil。
	Init() error

	// Tick 调用 ObjectI.Tick
	Tick(tickCount int64, nowMilli int64)

	// CloseRequested 返回首次登记的关闭原因及是否请求关闭。
	// 必须是不加锁、不阻塞的读取，可能在 worker 的 mailbox 锁内调用，
	// 也可能与 bypass 调用方的写并发；任意 goroutine 在任意时刻（含 Destroy 之后）均可调用。
	CloseRequested() (CloseReason, bool)

	// Activity 返回正在执行的回调标签，仅用于诊断；并发读取时字段组合允许不精确。
	// 必须是不加锁、不阻塞的读取，任意 goroutine 在任意时刻（含 Destroy 之后）均可调用。
	Activity() Activity

	// BeginDestroy 开始销毁对象
	// 进入这个阶段后，object 将不再接受 rpc 请求、不再创建 stream 连接
	// 等待 stream 接收结束（或超时）后，进入 Destroy 阶段
	// 必须立即返回；网络发送与等待在后台进行，返回的 channel 表示等待完成。
	BeginDestroy(context.Context) <-chan struct{}
	// Destroy 销毁对象
	// 调用用户对象的 Destroy 方法并释放分布式锁
	Destroy(reason CloseReason) error
}
