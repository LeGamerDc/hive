package stream

import (
	"github.com/legamerdc/hive/stream/proto"
	"google.golang.org/grpc/metadata"
)

// encodeMeta 将 gRPC metadata 编码到 proto Message 中
// 用于在 stream 消息中透传自定义元数据
func encodeMeta(md metadata.MD, m *proto.Message) {
	m.Meta = &proto.MessageMeta{
		Kvs: make([]*proto.MessageMetaKv, 0, len(md)),
	}
	for k, v := range md {
		m.Meta.Kvs = append(m.Meta.Kvs, &proto.MessageMetaKv{
			Key:    k,
			Values: v,
		})
	}
}

// decodeMeta 从 proto Message 中解码 gRPC metadata
// 返回 nil 表示消息中没有元数据
func decodeMeta(m *proto.Message) metadata.MD {
	if m.Meta != nil {
		md := make(metadata.MD, len(m.Meta.Kvs))
		for _, kv := range m.Meta.Kvs {
			md.Set(kv.Key, kv.Values...)
		}
		return md
	}
	return nil
}

// resetPayload 清除消息中的 payload 引用，避免复用结构体长期持有大对象
func resetPayload(m *proto.Message) {
	m.Data = nil
	m.Meta = nil
	m.TraceId = ""
}
