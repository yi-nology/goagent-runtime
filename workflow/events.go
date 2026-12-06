package workflow

import (
	"context"
	"time"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/eventbus"
)

// 事件类型词表（snake_case，ADR-0011）。
//
// `agent.*` 是 agentloop 的既有事实面，已冻结不再扩张；本包是新的执行模型，
// 事件按 snake_case 落在自己的 `workflow_*` 族。run 身份走载荷键 run_id
// （与 agentloop 同款），不另造 run_started 语义族。
const (
	// EventRunStarted 一次运行开始（或从恢复点继续）。
	EventRunStarted = "workflow_run_started"
	// EventStepStarted 节点一次尝试开始。
	EventStepStarted = "workflow_step_started"
	// EventStepFinished 节点收口（succeeded / skipped / failed）。
	EventStepFinished = "workflow_step_finished"
	// EventGatePending 人工闸挂起（载荷带 pending_node / pending_token /
	// prompt——决策人离线收集的锚点）。
	EventGatePending = "workflow_gate_pending"
	// EventGateExpired 人工闸决策超时（节点转 expired，运行落 failed）。
	EventGateExpired = "workflow_gate_expired"
	// EventRunFinished 运行收口（succeeded / failed）。
	EventRunFinished = "workflow_run_finished"
)

// Emitter 事件发射面（与 agentloop.Emitter 同形，宿主已有实现可直接复用；
// nil = 不出事件）。
type Emitter interface {
	Publish(ctx context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error
}

// JointCommitter 快照+事件单事务提交面（与 storage.JointCommitter 同形，
// PG / SQLite 的联合提交实现可直接传入）。
type JointCommitter interface {
	CommitWithEvents(ctx context.Context, snap checkpoint.Snapshot, events []eventbus.Event) error
}

type busEmitter struct{ bus *eventbus.Bus }

func (b busEmitter) Publish(_ context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error {
	b.bus.Broadcast(eventbus.Event{
		SessionID: sessionID, CaseID: caseID, StepID: stepID,
		Type: typ, Level: level, Payload: payload, OccurredAt: time.Now(),
	})
	return nil
}

// emit 出事件。Joint 模式只累计、随下一次快照提交原子落库后再广播；
// 非 Joint 即时发。发射失败计数并回调（可观测面，不静默吞）。
func (e *Engine) emit(ctx context.Context, st *runState, typ string, payload map[string]any) {
	if e.cfg.Emitter == nil && e.cfg.Joint == nil {
		return
	}
	if payload == nil {
		payload = map[string]any{}
	}
	payload["run_id"] = st.runID
	// 步骤级 executor 优先：workflow_step_* 载荷自带节点执行体，不能被
	// 引擎级身份覆盖（Trace 的 StepTrace.Executor 靠它回答「这步谁跑的」）。
	if existing, _ := payload["executor"].(string); existing == "" && e.cfg.Executor != "" {
		payload["executor"] = e.cfg.Executor
	}
	if existing, _ := payload["machine"].(string); existing == "" && e.cfg.Machine != "" {
		payload["machine"] = e.cfg.Machine
	}
	if existing, _ := payload["selection_reason"].(string); existing == "" && e.cfg.SelectionReason != "" {
		payload["selection_reason"] = e.cfg.SelectionReason
	}
	if e.cfg.Joint != nil {
		st.mu.Lock()
		st.pendings = append(st.pendings, eventbus.Event{
			SessionID: st.runID, Type: typ, Level: "info",
			Payload: payload, OccurredAt: time.Now(),
		})
		st.mu.Unlock()
		return
	}
	if err := e.cfg.Emitter.Publish(ctx, st.runID, "", nil, typ, "info", payload); err != nil {
		st.mu.Lock()
		st.emitFailed++
		st.mu.Unlock()
		if e.cfg.OnEmitError != nil {
			e.cfg.OnEmitError(err)
		}
	}
}
