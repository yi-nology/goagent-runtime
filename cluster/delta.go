package cluster

import (
	"context"
	"maps"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
)

// DurableDeltaSink 把远程执行机的增量回调接到 **durable 事件面**，作为
// 「跨副本 / 跨网段消费增量」的宿主桥接参考实现。
//
// # 它补的是哪一段
//
// RemoteConfig.DeltaSink 是**执行机本机**回调（#61）：控制面与执行机跨网段
// 时，宿主得自建传输。本函数给出一条不新建中间件的路径：
//
//   - 执行机侧：`DeltaSink = cluster.DurableDeltaSink(publisher, executor, machine)`，
//     publisher 用 `eventbus.NewDurablePublisher(bus, store)` 构造，store 是
//     宿主共享的 eventbus.Store（PG/SQLite 参考实现在 pgstore/sqliteadapter）；
//   - 控制面侧：用 `eventbus.NewTailer(同一 store, hub, ...)` 按游标尾随，
//     断连后从最后游标补读（durable 面自带「不丢帧」契约）。
//
// 事件类型沿用 agentloop 的 `content_delta`；载荷原样搬运，另附
// `executor` / `machine` 身份（与 Trace 的执行身份面同口径）。
//
// # 失败语义
//
// DeltaSink 签名没有错误通道：发布失败（store 故障）由 DurablePublisher 的
// `OnDrop` 留痕并**放弃广播**（不伪造游标、不阻塞模型流）。宿主需要观测
// 丢帧时给 publisher 装配 OnDrop——这是事件面的既有契约，不在本函数里
// 另造错误通道。
func DurableDeltaSink(pub *eventbus.DurablePublisher, executor, machine string) func(ctx context.Context, sessionID string, payload map[string]any) {
	return func(ctx context.Context, sessionID string, payload map[string]any) {
		if pub == nil {
			return
		}
		body := maps.Clone(payload)
		if body == nil {
			body = map[string]any{}
		}
		if executor != "" {
			body["executor"] = executor
		}
		if machine != "" {
			body["machine"] = machine
		}
		// 发布失败走 DurablePublisher 的 OnDrop（DeltaSink 无错误返回）；
		// 不 panic、不阻塞模型流。
		_, _ = pub.Publish(ctx, eventbus.Event{
			SessionID: sessionID,
			Type:      agentloop.EventContentDelta,
			Level:     "info",
			Payload:   body,
		})
	}
}
