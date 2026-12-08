// events.go —— 回合循环的状态事件与流式增量观测发射面。
package agentloop

import (
	"context"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/chat"
)

// Emitter 事件发射面。eventbus.DurablePublisher 与本包的 busEmitter
// 都满足它；nil = 不出事件。
type Emitter interface {
	Publish(ctx context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error
}

// decorateEventPayload 注入本次执行的统一身份面字段（run_id/executor/machine/selection_reason）。
func (l *Loop) decorateEventPayload(st *runState, payload map[string]any) map[string]any {
	if payload == nil {
		payload = map[string]any{}
	}
	payload["run_id"] = st.runID
	if l.cfg.Executor != "" {
		payload["executor"] = l.cfg.Executor
	}
	if l.cfg.Machine != "" {
		payload["machine"] = l.cfg.Machine
	}
	if l.cfg.SelectionReason != "" {
		payload["selection_reason"] = l.cfg.SelectionReason
	}
	return payload
}

// emit 出事件。Joint 模式（Config.Joint 非 nil）= 只累计不发送——事件行
// 与快照行同生共死（issue #2 主体），随下一次 commit 单事务落库后统一广播。
// 非 Joint：即时发（Emitter nil+Bus=内置纯广播；Emitter=持久化+广播）。
// 发射失败不再静默吞（issue #2 可观测面）：计数 Result.EmitFailed +
// OnEmitError 回调。
//
// ★ **流式增量不走这条路径**（见 emitDelta）：增量是观测面不是状态面。
func (l *Loop) emit(ctx context.Context, st *runState, typ string, payload map[string]any) {
	if l.cfg.Emitter == nil && l.cfg.Joint == nil {
		return
	}
	payload = l.decorateEventPayload(st, payload)
	if l.cfg.Joint != nil {
		st.pendings = append(st.pendings, eventbus.Event{
			SessionID: st.sessionID, Type: typ, Level: "info",
			Payload: payload, OccurredAt: time.Now(),
		})
		return
	}
	if err := l.cfg.Emitter.Publish(ctx, st.sessionID, "", nil, typ, "info", payload); err != nil {
		st.res.EmitFailed++
		if l.cfg.OnEmitError != nil {
			l.cfg.OnEmitError(err)
		}
	}
}

// deltaPayload 把一片流式增量摊成事件载荷：kind/text 原样，带工具调用
// 片段或计量片段时一并带上结构化字段。
func deltaPayload(d chat.Delta) map[string]any {
	payload := map[string]any{"kind": d.Kind, "text": d.Text}
	if d.ToolCall != nil {
		payload["tool_call"] = map[string]any{
			"index":     d.ToolCall.Index,
			"id":        d.ToolCall.ID,
			"name":      d.ToolCall.Name,
			"arguments": d.ToolCall.Arguments,
		}
	}
	if d.Usage != nil {
		payload["usage"] = map[string]any{
			"prompt_tokens":     d.Usage.PromptTokens,
			"completion_tokens": d.Usage.CompletionTokens,
			"total_tokens":      d.Usage.TotalTokens,
		}
	}
	return payload
}

// emitDelta 流式增量：**只广播，不落事件行**。
//
// 为什么与其它事件分路：流式增量是**观测面**（瞬时碎片），不是状态面。
// Joint 形态下事件面就是落库面（事件行 = 状态面的一行）——把碎片塞进去
// 会污染状态面，也会打破「一轮四事件」那条判据（issue #9 的口径）。
// 故 Joint 形态走总线**即时广播**（逐片体验），不进 pendings。
//
// 非 Joint 形态：与其它事件同路径（Emitter），宿主既有采集方式不变。
//
// 背压：总线广播是**非阻塞**的（订阅方缓冲满则丢弃并计数）⇒ 宿主 SSE 写慢
// 不会反压模型流；片段因此可能丢——观测面允许丢，状态面不允许。
func (l *Loop) emitDelta(ctx context.Context, st *runState, payload map[string]any) {
	payload = l.decorateEventPayload(st, payload)
	// 宿主通道优先（#61）：单出口交给宿主，不再叠加 Bus 广播（防双发）。
	if l.cfg.DeltaSink != nil {
		l.cfg.DeltaSink(ctx, st.sessionID, payload)
		return
	}
	if l.cfg.Joint != nil {
		if l.cfg.Bus != nil {
			l.cfg.Bus.Broadcast(eventbus.Event{
				SessionID: st.sessionID, Type: EventContentDelta,
				Level: "info", Payload: payload, OccurredAt: time.Now(),
			})
		}
		return
	}
	if l.cfg.Emitter == nil {
		return
	}
	if err := l.cfg.Emitter.Publish(ctx, st.sessionID, "", nil, EventContentDelta, "info", payload); err != nil {
		st.res.EmitFailed++
		if l.cfg.OnEmitError != nil {
			l.cfg.OnEmitError(err)
		}
	}
}
