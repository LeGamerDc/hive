package dispatcher

import (
	"context"
	"errors"
	"time"

	"github.com/legamerdc/hive/algo/utils/panicwrap"
	sctx "github.com/legamerdc/hive/context"
	"github.com/legamerdc/hive/core"
	"github.com/legamerdc/hive/logger"
	"go.uber.org/zap"
)

// disconnectTimeout bounds how long Disconnect waits for the object's worker to run
// the cleanup task. It only guards against a genuinely stuck worker; normal cleanup
// completes near-instantly.
const disconnectTimeout = 5 * time.Second

var _ core.StreamConnector = (*Dispatcher)(nil)

// Stable strings referenced by activity labels; never modify them.
var (
	connectActivity    = "connect"
	handleActivity     = "handle"
	disconnectActivity = "disconnect"
)

type streamToken struct {
	d   *Dispatcher
	key core.ObjectKey
	mo  *ManagedObject
	oh  core.ObjectStreamHandler
}

func (d *Dispatcher) Connect(ss core.ServerStream) (h core.StreamHandler, e error) {
	// 路由信息已经由 stream/server.go 从 metadata 中提取到 context 中了
	// 直接从 ss.Context() 获取即可
	ctx := ss.Context()
	ns := sctx.GetNamespace(ctx)
	routeKey, objectKey := sctx.GetRouteAndObjectKey(ctx)
	key := core.ObjectKey{
		Namespace: ns,
		RouteKey:  routeKey,
		ObjectKey: objectKey,
	}

	var oh core.ObjectStreamHandler
	var managed *ManagedObject
	var connectErr error
	if pe := d.Process(ss.Context(), key, func(obj core.WrapObject, err error) {
		if err != nil {
			connectErr = err
			return
		}
		if mo, ok := obj.(*ManagedObject); ok {
			mo.SetActivity(core.ActivityStream, &connectActivity, 0)
			defer mo.ClearActivity()
			if mo.IsHalting() {
				connectErr = core.ErrHalting
				return
			}
			if pe := panicwrap.Do(func() {
				oh = mo.Object().OnConnect(ss)
			}); pe != nil {
				connectErr = pe
				return
			}
			// Finish CONNECTED before exposing this stream to BeginDestroy.
			// If OnConnect already confirmed, this sends nothing (the current
			// stream implementation returns an "already called" error).
			// As with the stream server's automatic confirmation, connection
			// validity is checked through its context below.
			_ = ss.ConfirmConnected(nil)
			managed = mo
			if ss.Context().Err() == nil {
				mo.RegisterStream(ss)
			}
			return
		}
		connectErr = core.ErrNotStateful
	}); pe != nil {
		return nil, pe
	}
	if connectErr != nil {
		return nil, connectErr
	}
	return &streamToken{d: d, key: key, mo: managed, oh: oh}, nil
}

func (t *streamToken) Handle(ctx context.Context, api int32, data []byte) {
	// 用 TryDispatch 而非 Dispatch：stream 存续期间 worker 通常存在，但对象可能正在
	// 销毁、worker 已被移除。此时入站消息不应把对象重新拉起（会复活僵尸 object），
	// 遇到对象不存在直接丢弃。
	if e := t.d.wm.TryDispatch(t.key, func(obj core.WrapObject, err error) {
		if err != nil {
			return
		}
		mo, ok := obj.(*ManagedObject)
		if !ok || mo != t.mo {
			return
		}
		mo.SetActivity(core.ActivityStream, &handleActivity, api)
		defer mo.ClearActivity()
		if t.oh != nil {
			t.oh.Handle(ctx, api, data)
		}
	}); e != nil {
		logger.Warn("dispatch stream message failed", zap.Error(e),
			zap.String("key", t.key.String()))
	}
}

func (t *streamToken) Disconnect(ss core.ServerStream) {
	// 挂在 dispatcher 生命周期上，节点关闭时不会白等 disconnectTimeout。
	ctx, cf := context.WithTimeout(t.d.ctx, disconnectTimeout)
	defer cf()
	// 使用 TryProcess 而非 Process：object 断连时可能正处于销毁流程
	// （BeginDestroy -> Destroy），其 worker 可能已被移除。此时不应通过
	// Dispatch 把 object 重新拉起（会产生一个没有 stream 的僵尸 object）。
	// TryProcess 遇到 object 不存在会直接返回 ErrObjectNotExist。
	err := t.d.TryProcess(ctx, t.key, func(obj core.WrapObject, err error) {
		if err != nil {
			return
		}
		mo, ok := obj.(*ManagedObject)
		if !ok || mo != t.mo {
			return
		}
		mo.SetActivity(core.ActivityStream, &disconnectActivity, 0)
		defer mo.ClearActivity()
		mo.UnregisterStream(ss)
		if t.oh != nil {
			t.oh.Disconnect()
		}
	})
	// object 已销毁（worker 不存在）是正常终态：object 的 Destroy 会整体清理
	// 所有 stream，此时 UnregisterStream/Disconnect 不执行也没有影响，无需告警。
	if err == nil || errors.Is(err, core.ErrObjectNotExist) {
		return
	}
	logger.Warn("stream disconnect failed", zap.Error(err),
		zap.String("key", t.key.String()))
}
