package trace

import (
	"time"

	"github.com/yi-nology/goagent-runtime/workflow"
)

// StepTrace 一次步骤执行（定步执行模型；workflow.* 事件投影）。
//
// 与 TurnTrace 并列而不是嵌套：Loop 的下一步由模型定、Pipeline 的下一步由
// 依赖图定（ADR-0010），两种执行模型共享 Run 身份，但控制流不同——硬造
// 统一的 Round/Step 抽象会把一方扭曲成另一方的模拟。
type StepTrace struct {
	StepID   string
	Kind     string
	Executor string
	Machine  string
	Status   string
	Started  time.Time
	Ended    time.Time
	// PendingToken / InputDigest 人工闸挂起时的决策令牌与被审批输入摘要
	//（「审批绑定哪个版本」的读面，issue #87 九问之一）。
	PendingToken string
	InputDigest  string
	// Attempts 尝试序列（按到达序；重试/接管各自一条）。
	Attempts []AttemptTrace
}

// AttemptTrace 一次步骤尝试。
type AttemptTrace struct {
	Attempt         int
	Executor        string
	Machine         string
	SelectionReason string
	Status          string
	Error           string
	Started         time.Time
	Ended           time.Time
}

func (s StepTrace) clone() StepTrace {
	out := s
	if s.Attempts != nil {
		out.Attempts = append([]AttemptTrace(nil), s.Attempts...)
	}
	return out
}

// step 按 StepID 取（或建）步骤记录。
func (r *RunTrace) step(id string) *StepTrace {
	for i := range r.Steps {
		if r.Steps[i].StepID == id {
			return &r.Steps[i]
		}
	}
	r.Steps = append(r.Steps, StepTrace{StepID: id})
	return &r.Steps[len(r.Steps)-1]
}

// attempt 取指定尝试号的记录；没有则补一条（事件乱序/跳过 started 的防御）。
func (s *StepTrace) attempt(n int) *AttemptTrace {
	for i := range s.Attempts {
		if s.Attempts[i].Attempt == n {
			return &s.Attempts[i]
		}
	}
	s.Attempts = append(s.Attempts, AttemptTrace{Attempt: n})
	return &s.Attempts[len(s.Attempts)-1]
}

// handleWorkflow 把 workflow.* 事件投影进 Run.Steps。未知类型忽略。
func handleWorkflow(run *RunTrace, typ string, payload map[string]any, at time.Time) bool {
	switch typ {
	case workflow.EventRunStarted:
		if s := payloadString(payload, "status"); s != "" {
			run.Status = s
		}
	case workflow.EventRunFinished:
		run.Status = payloadString(payload, "status")
		run.Error = payloadString(payload, "error")
		run.EndedAt = at
	case workflow.EventStepStarted:
		step := run.step(payloadString(payload, "node_id"))
		if k := payloadString(payload, "kind"); k != "" {
			step.Kind = k
		}
		if x := payloadString(payload, "executor"); x != "" {
			step.Executor = x
		}
		if m := payloadString(payload, "machine"); m != "" {
			step.Machine = m
		}
		if step.Started.IsZero() {
			step.Started = at
		}
		attempt := step.attempt(payloadInt(payload, "attempt"))
		attempt.Started = at
		attempt.Executor = step.Executor
		attempt.Machine = step.Machine
		attempt.SelectionReason = payloadString(payload, "selection_reason")
	case workflow.EventStepFinished:
		step := run.step(payloadString(payload, "node_id"))
		status := payloadString(payload, "status")
		step.Status = status
		step.Ended = at
		if k := payloadString(payload, "kind"); k != "" {
			step.Kind = k
		}
		if x := payloadString(payload, "executor"); x != "" {
			step.Executor = x
		}
		if m := payloadString(payload, "machine"); m != "" {
			step.Machine = m
		}
		attempt := step.attempt(payloadInt(payload, "attempt"))
		attempt.Status = status
		attempt.Error = payloadString(payload, "error")
		attempt.Ended = at
		attempt.Executor = step.Executor
		attempt.Machine = step.Machine
	case workflow.EventGatePending:
		step := run.step(payloadString(payload, "node_id"))
		step.Status = "waiting_approval"
		step.PendingToken = payloadString(payload, "pending_token")
		step.InputDigest = payloadString(payload, "input_digest")
		appendApproval(run, ApprovalTrace{
			StepID:       step.StepID,
			PendingToken: step.PendingToken,
			InputDigest:  step.InputDigest,
			At:           at,
		})
	case workflow.EventGateExpired:
		step := run.step(payloadString(payload, "node_id"))
		step.Status = "expired"
		step.Ended = at
	default:
		return false
	}
	return true
}
