package trace_test

import (
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/trace"
	"github.com/yi-nology/goagent-runtime/workflow"
)

func TestWorkflowStepAttemptProjection(t *testing.T) {
	col := trace.NewCollector()
	at := time.Now()
	emit := func(typ string, payload map[string]any) {
		col.Handle(eventbus.Event{
			SessionID: "wf-run", Type: typ, Payload: payload, OccurredAt: at,
		})
	}
	emit(workflow.EventRunStarted, map[string]any{"run_id": "wf-run", "status": "running"})
	// 步骤 a：一次成功。
	emit(workflow.EventStepStarted, map[string]any{"run_id": "wf-run", "node_id": "a", "kind": "script", "attempt": 1})
	emit(workflow.EventStepFinished, map[string]any{"run_id": "wf-run", "node_id": "a", "kind": "script", "attempt": 1, "status": "succeeded"})
	// 人工闸 g：挂起（带令牌与输入摘要）→ 决策后成功。
	emit(workflow.EventGatePending, map[string]any{
		"run_id": "wf-run", "node_id": "g", "pending_token": "g#1",
		"input_digest": "sha256:abc", "attempt": 1,
	})
	emit(workflow.EventStepFinished, map[string]any{
		"run_id": "wf-run", "node_id": "g", "kind": "gate", "attempt": 1, "status": "succeeded",
	})
	// 步骤 b：第一次失败、第二次成功（Attempt 换代）。
	emit(workflow.EventStepStarted, map[string]any{"run_id": "wf-run", "node_id": "b", "kind": "agent", "attempt": 1, "executor": "codex"})
	emit(workflow.EventStepFinished, map[string]any{
		"run_id": "wf-run", "node_id": "b", "kind": "agent", "attempt": 1,
		"status": "failed", "error": "boom",
	})
	emit(workflow.EventStepStarted, map[string]any{"run_id": "wf-run", "node_id": "b", "kind": "agent", "attempt": 2})
	emit(workflow.EventStepFinished, map[string]any{
		"run_id": "wf-run", "node_id": "b", "kind": "agent", "attempt": 2, "status": "succeeded",
	})
	emit(workflow.EventRunFinished, map[string]any{"run_id": "wf-run", "status": "succeeded"})

	sess, ok := col.Session("wf-run")
	if !ok || len(sess.Runs) != 1 {
		t.Fatalf("会话层级不对: %+v", sess)
	}
	run := sess.Runs[0]
	if run.Status != "succeeded" || run.EndedAt.IsZero() {
		t.Fatalf("Run 收口不对: %+v", run)
	}
	if len(run.Steps) != 3 {
		t.Fatalf("步骤数 = %d，want 3: %+v", len(run.Steps), run.Steps)
	}
	byID := map[string]trace.StepTrace{}
	for _, s := range run.Steps {
		byID[s.StepID] = s
	}
	if byID["a"].Status != "succeeded" || byID["a"].Kind != "script" {
		t.Fatalf("步骤 a 不对: %+v", byID["a"])
	}
	if byID["b"].Executor != "codex" {
		t.Fatalf("步骤 b 的执行体身份丢失: %+v", byID["b"])
	}
	g := byID["g"]
	if g.Status != "succeeded" || g.PendingToken != "g#1" || g.InputDigest != "sha256:abc" {
		t.Fatalf("人工闸读面不对: %+v", g)
	}
	b := byID["b"]
	if len(b.Attempts) != 2 {
		t.Fatalf("b 尝试数 = %d，want 2: %+v", len(b.Attempts), b.Attempts)
	}
	if b.Attempts[0].Status != "failed" || b.Attempts[0].Error != "boom" {
		t.Fatalf("第 1 次尝试不对: %+v", b.Attempts[0])
	}
	if b.Attempts[1].Status != "succeeded" || b.Attempts[1].Attempt != 2 {
		t.Fatalf("第 2 次尝试不对: %+v", b.Attempts[1])
	}

	// 副本隔离：改返回值不影响 Collector。
	run.Steps[0].Status = "hacked"
	again, _ := col.Session("wf-run")
	if again.Runs[0].Steps[0].Status == "hacked" {
		t.Fatal("Session 返回的副本与 Collector 共享 Steps")
	}
}

func TestWorkflowRunFailureProjection(t *testing.T) {
	col := trace.NewCollector()
	at := time.Now()
	col.Handle(eventbus.Event{
		SessionID: "wf-fail", Type: workflow.EventRunFinished,
		Payload:    map[string]any{"run_id": "wf-fail", "status": "failed", "error": "node failed"},
		OccurredAt: at,
	})
	sess, _ := col.Session("wf-fail")
	if len(sess.Runs) != 1 || sess.Runs[0].Status != "failed" || sess.Runs[0].Error != "node failed" {
		t.Fatalf("失败收口投影不对: %+v", sess.Runs)
	}
}
