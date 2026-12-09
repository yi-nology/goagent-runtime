package cluster

import (
	"context"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/pgstore"
)

// DeltaBridge 跨副本/跨网段增量事件的**参考桥接**：执行机的 DeltaSink 把
// 流式片段写进共享事件面，控制面按游标补读。
//
// 这不是新事件系统——事件类型复用 agentloop.EventContentDelta，存储复用
// pgstore.EventStore（与 session.result 同一条 PG 事件面）。断连补读用
// 游标（Read 返回 next）。长连接面（SSE 推送 + 断线降级补读的参考传输）
// 见 deltapush.go 的 DeltaStreamServer/DeltaStreamClient——读的就是本桥接
// 的同一个源（runtime#178）。
type DeltaBridge struct {
	events  *pgstore.EventStore
	onError func(error)
}

// DeltaBridgeOption 桥接装配项。
type DeltaBridgeOption func(*DeltaBridge) error

// WithDeltaError 增量写入失败回调（可选；DeltaSink 签名没有 error 返回，
// 失败必须从这里可见，不静默吞）。
func WithDeltaError(fn func(error)) DeltaBridgeOption {
	return func(b *DeltaBridge) error {
		b.onError = fn
		return nil
	}
}

// NewDeltaBridge 装配增量桥接（events 必填）。
func NewDeltaBridge(events *pgstore.EventStore, opts ...DeltaBridgeOption) (*DeltaBridge, error) {
	if events == nil {
		return nil, errors.New("cluster: 增量桥接缺事件存储")
	}
	b := &DeltaBridge{events: events}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(b); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// Sink 可直接作为 RemoteConfig/Cluster.Config 的 DeltaSink。
//
// 每片写一条 agent.content_delta 事件；写入失败走 onError（不阻断流——片段
// 是观测面，丢失允许，但必须可见）。
func (b *DeltaBridge) Sink(ctx context.Context, sessionID string, payload map[string]any) {
	_, err := b.events.Insert(ctx, eventbus.Event{
		SessionID:  sessionID,
		Type:       agentloop.EventContentDelta,
		Level:      "info",
		Payload:    payload,
		OccurredAt: time.Now(),
	})
	if err != nil && b.onError != nil {
		b.onError(err)
	}
}

// Read 从游标后读增量片段（过滤为 agent.content_delta），返回新游标。
//
// 游标推进到本批**全部事件**的最大 ID（包含非增量事件），避免同一批里的
// 非增量事件被反复扫描；limit<=0 用 200。
func (b *DeltaBridge) Read(ctx context.Context, cursor uint64, limit int) ([]eventbus.Event, uint64, error) {
	if limit <= 0 {
		limit = 200
	}
	evs, err := b.events.ListAfter(ctx, cursor, limit)
	if err != nil {
		return nil, cursor, errors.Wrap(err, "cluster: 读增量事件失败")
	}
	out := make([]eventbus.Event, 0, len(evs))
	next := cursor
	for _, ev := range evs {
		if ev.ID > next {
			next = ev.ID
		}
		if ev.Type == agentloop.EventContentDelta {
			out = append(out, ev)
		}
	}
	return out, next, nil
}
