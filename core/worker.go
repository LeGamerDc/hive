package core

import (
	"context"
	"fmt"
)

// ObjectKey 对象标识
type ObjectKey struct {
	Namespace string // 命名空间，用于隔离不同的业务场景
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
type ManagedObjectI interface {
	WrapObject

	// Init 初始化对象
	// 调用 ObjectManagerI.Occupy 完成唯一性协商并创建用户对象
	Init() error

	// Tick 调用 ObjectI.Tick
	Tick(tickCount int64, nowMilli int64)

	// BeginDestroy 开始销毁对象
	// 进入这个阶段后，object 将不再接受 rpc 请求、不再创建 stream 连接
	// 等待 stream 接收结束（或超时）后，进入 Destroy 阶段
	BeginDestroy(context.Context) <-chan struct{}
	// Destroy 销毁对象
	// 调用用户对象的 Destroy 方法并释放分布式锁
	Destroy(reason CloseReason) error
}
