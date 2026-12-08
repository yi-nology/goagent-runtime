// Package eventutil —— 进程内 eventbus → Emitter 的共享装配（原 goagent-runtime
// 内部 agentloop 与 workflow 各持一份逐字同形的 busEmitter；第三种执行模型出现
// 前先归一）。Emitter 接口本体仍归各执行模型（ADR-0010 两模型分立），本包只共享
// 「bus → Publish」这一个实现体。
// 生命周期: Experimental（内部共享装配包，不对外导出）
package eventutil

import (
	"context"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// BusEmitter 把 eventbus.Bus 的广播包装成 Publish 形态（embedded 形态默认发射器）。
type BusEmitter struct{ Bus *eventbus.Bus }

// Publish 实现 Emitter 形态的发射：立即广播（进程内 fire-and-forget，无失败语义）。
func (e BusEmitter) Publish(_ context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error {
	e.Bus.Broadcast(eventbus.Event{
		SessionID: sessionID, CaseID: caseID, StepID: stepID,
		Type: typ, Level: level, Payload: payload, OccurredAt: time.Now(),
	})
	return nil
}
