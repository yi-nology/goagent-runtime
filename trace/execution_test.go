package trace_test

import (
	"context"

	"github.com/oekit/pkg/errors"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/cost"
	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/artifactstore"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/externalharness"
	"github.com/yi-nology/goagent-runtime/runtime"
	"github.com/yi-nology/goagent-runtime/trace"
	"github.com/yi-nology/goagent-runtime/workflow"
)

func feed(col *trace.Collector, sessionID, typ string, payload map[string]any) {
	col.Handle(eventbus.Event{
		SessionID: sessionID, Type: typ, Payload: payload, OccurredAt: time.Now(),
	})
}

func TestAnswerNativeLoopIdentity(t *testing.T) {
	col := trace.NewCollector()
	const sess, run = "sess-native", "run-native"
	feed(col, sess, agentloop.EventRoundStart, map[string]any{
		"run_id": run, "round": 1,
		"executor": "worker-1", "machine": "replica-a",
		"selection_reason": "least-loaded",
		"usage": map[string]any{
			"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15,
		},
	})
	feed(col, sess, agentloop.EventSessionState, map[string]any{
		"run_id": run, "status": "succeeded",
	})

	ans, ok := col.Answer(sess, run)
	if !ok {
		t.Fatal("Answer 未找到运行")
	}
	if ans.Executor != "worker-1" || ans.Machine != "replica-a" || ans.SelectionReason != "least-loaded" {
		t.Fatalf("执行身份不对: %+v", ans)
	}
	if ans.Status != "succeeded" || ans.Recoverable {
		t.Fatalf("状态/可恢复性不对: %+v", ans)
	}
	if ans.Usage.Known.TotalTokens != 15 || !ans.Usage.Complete() {
		t.Fatalf("用量不对: %+v", ans.Usage)
	}
}

func TestAnswerWorkflowAttemptIdentityAndApproval(t *testing.T) {
	col := trace.NewCollector()
	const sess, run = "sess-wf", "run-wf"
	feed(col, sess, workflow.EventRunStarted, map[string]any{
		"run_id": run, "status": "running", "executor": "workflow-engine", "machine": "replica-a",
	})
	feed(col, sess, workflow.EventStepStarted, map[string]any{
		"run_id": run, "node_id": "extract", "kind": "script", "attempt": 1,
		"executor": "script-runner", "machine": "replica-a", "selection_reason": "isolated",
	})
	feed(col, sess, workflow.EventStepFinished, map[string]any{
		"run_id": run, "node_id": "extract", "kind": "script", "attempt": 1, "status": "succeeded",
	})
	feed(col, sess, workflow.EventGatePending, map[string]any{
		"run_id": run, "node_id": "review", "pending_token": "review#1",
		"input_digest": "sha256:abc",
	})
	feed(col, sess, workflow.EventStepFinished, map[string]any{
		"run_id": run, "node_id": "review", "kind": "gate", "attempt": 1, "status": "succeeded",
	})
	feed(col, sess, workflow.EventRunFinished, map[string]any{"run_id": run, "status": "succeeded"})

	ans, ok := col.Answer(sess, run)
	if !ok {
		t.Fatal("Answer 未找到运行")
	}
	if ans.Executor != "workflow-engine" || ans.Machine != "replica-a" {
		t.Fatalf("Run 身份不对: %+v", ans)
	}
	var extract trace.StepTrace
	sessTrace, _ := col.Session(sess)
	for _, step := range sessTrace.Runs[0].Steps {
		if step.StepID == "extract" {
			extract = step
		}
	}
	if extract.Executor != "script-runner" || extract.Machine != "replica-a" {
		t.Fatalf("步骤身份不对: %+v", extract)
	}
	if len(extract.Attempts) != 1 || extract.Attempts[0].Executor != "script-runner" ||
		extract.Attempts[0].Machine != "replica-a" || extract.Attempts[0].SelectionReason != "isolated" {
		t.Fatalf("尝试身份不对: %+v", extract.Attempts)
	}
	if len(ans.Approvals) != 1 {
		t.Fatalf("审批节点数 = %d，want 1: %+v", len(ans.Approvals), ans.Approvals)
	}
	a := ans.Approvals[0]
	if a.StepID != "review" || a.PendingToken != "review#1" || a.InputDigest != "sha256:abc" {
		t.Fatalf("审批绑定不对: %+v", a)
	}
}

func TestAnswerExternalExecutionUsageUnknown(t *testing.T) {
	col := trace.NewCollector()
	const sess = "sess-external"
	unknown := trace.ExecutionResult{
		RunID: "ext-unknown", Executor: "codex", Machine: "remote-1",
		Status: "failed", Error: "harness failed", UsageReported: false,
	}
	feed(col, sess, trace.EventExecutionResult, unknown.Payload())
	ans, ok := col.Answer(sess, "ext-unknown")
	if !ok {
		t.Fatal("外部执行结果未投影")
	}
	if ans.Executor != "codex" || ans.Machine != "remote-1" || ans.Error != "harness failed" {
		t.Fatalf("外部执行身份/失败原因不对: %+v", ans)
	}
	if ans.Usage.UnknownExecutions != 1 || ans.Usage.Complete() {
		t.Fatalf("未回报用量必须标 unknown: %+v", ans.Usage)
	}

	reported := trace.ExecutionResult{
		RunID: "ext-known", Executor: "codex", Machine: "remote-2",
		Status: "succeeded", UsageReported: true,
		Usage: chat.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10},
	}
	feed(col, sess, trace.EventExecutionResult, reported.Payload())
	ans, _ = col.Answer(sess, "ext-known")
	if ans.Usage.ReportedExecutions != 1 || ans.Usage.Known.TotalTokens != 10 || !ans.Usage.Complete() {
		t.Fatalf("已回报用量聚合不对: %+v", ans.Usage)
	}
}

func TestArtifactAndHandoffProjection(t *testing.T) {
	col := trace.NewCollector()
	const sess, run = "sess-art", "run-art"
	ref := artifact.NewRef("report-1", []byte("hello"))
	ev, err := artifact.NewRegisteredEvent(ref, "report", "审查报告", 3, "text/plain", 5)
	if err != nil {
		t.Fatal(err)
	}
	payload := ev.Payload()
	payload["step_id"] = "review"
	feed(col, sess, artifactstore.EventType, payload)

	feed(col, sess, trace.EventHandoffReceipt, trace.HandoffEvent{
		From: "worker-1", To: "worker-2", Status: "completed", Generation: 2,
	}.Payload())
	// 给事件一个 run_id（产物/交接事件由宿主归到具体运行）。
	// 上面两条没带 run_id，补一条带 run_id 的产物事件验证按运行归位。
	feed(col, sess, agentloop.EventRoundStart, map[string]any{
		"run_id": run, "round": 1,
		"executor": "worker-2", "machine": "replica-b",
	})
	feed(col, sess, artifactstore.EventType, map[string]any{
		"run_id": run, "artifact_id": ref.ID, "digest": ref.Digest.String(),
		"kind": "report", "title": "审查报告", "size": 5, "step_id": "review",
	})
	feed(col, sess, trace.EventHandoffReceipt, map[string]any{
		"run_id": run, "from": "worker-1", "to": "worker-2",
		"status": "completed", "generation": 2,
	})

	ans, ok := col.Answer(sess, run)
	if !ok {
		t.Fatal("Answer 未找到运行")
	}
	if len(ans.Artifacts) != 1 || ans.Artifacts[0].ID != ref.ID ||
		ans.Artifacts[0].StepID != "review" || ans.Artifacts[0].Digest != ref.Digest.String() {
		t.Fatalf("产物投影不对: %+v", ans.Artifacts)
	}
	if len(ans.Handoffs) != 1 || ans.Handoffs[0].From != "worker-1" ||
		ans.Handoffs[0].To != "worker-2" || ans.Handoffs[0].Generation != 2 {
		t.Fatalf("交接投影不对: %+v", ans.Handoffs)
	}
	if got := col.Artifacts(sess); len(got) != 2 {
		t.Fatalf("Artifacts 查询 = %d，want 2（含无 run_id 的那条）", len(got))
	}
	if got := col.Handoffs(sess); len(got) != 2 {
		t.Fatalf("Handoffs 查询 = %d，want 2", len(got))
	}
}

func TestCostByExecutorAttemptStep(t *testing.T) {
	col := trace.NewCollector()
	const sess, run = "sess-cost", "run-cost"
	events := []cost.Event{
		{Kind: cost.KindInputTokens, Amount: 10, Dims: map[string]string{
			trace.DimensionExecutor: "worker-1", trace.DimensionAttempt: "1", trace.DimensionStep: "extract",
		}},
		{Kind: cost.KindInputTokens, Amount: 5, Dims: map[string]string{
			trace.DimensionExecutor: "worker-2", trace.DimensionAttempt: "1", trace.DimensionStep: "extract",
		}},
		{Kind: cost.KindOutputTokens, Amount: 3, Dims: map[string]string{
			trace.DimensionExecutor: "worker-1", trace.DimensionAttempt: "2", trace.DimensionStep: "review",
		}},
	}
	for _, ev := range events {
		payload, err := trace.CostPayload(ev)
		if err != nil {
			t.Fatal(err)
		}
		payload["run_id"] = run
		feed(col, sess, trace.EventCostRecorded, payload)
	}
	byExecutor := col.CostBy(sess, run)
	if len(byExecutor) != 3 {
		t.Fatalf("按 executor 分组 = %d，want 3（executor×kind）: %+v", len(byExecutor), byExecutor)
	}
	// 确定性排序：input_tokens 在前，worker-1 在 worker-2 前。
	if byExecutor[0].Kind != string(cost.KindInputTokens) || byExecutor[0].Dims[trace.DimensionExecutor] != "worker-1" ||
		byExecutor[0].Amount != 10 {
		t.Fatalf("第一组不对: %+v", byExecutor[0])
	}
	byAll := col.CostBy(sess, run, trace.DimensionExecutor, trace.DimensionAttempt, trace.DimensionStep)
	if len(byAll) != 3 {
		t.Fatalf("按 executor/attempt/step 分组 = %d，want 3: %+v", len(byAll), byAll)
	}
	for _, total := range byAll {
		if total.Dims[trace.DimensionAttempt] == "" || total.Dims[trace.DimensionStep] == "" {
			t.Fatalf("维度缺失: %+v", total)
		}
	}
}

func TestFromDelegateExecution(t *testing.T) {
	ev := trace.FromDelegate("run-ext", "codex", "remote-1", delegate.Result{
		Lifecycle:    delegate.LifecycleCompleted,
		Completeness: delegate.CompletenessFull,
		Certainty:    delegate.CertaintyKnown,
		Artifacts:    []string{"art-1", "art-2"},
	}, chat.Usage{PromptTokens: 4, CompletionTokens: 2, TotalTokens: 6}, true)
	if err := ev.Validate(); err != nil {
		t.Fatalf("FromDelegate 产物不合法: %v", err)
	}
	if ev.Status != contract.StatusSucceeded || len(ev.Artifacts) != 2 {
		t.Fatalf("FromDelegate 映射不对: %+v", ev)
	}
	col := trace.NewCollector()
	feed(col, "sess-delegate", trace.EventExecutionResult, ev.Payload())
	ans, ok := col.Answer("sess-delegate", "run-ext")
	if !ok || ans.Executor != "codex" || ans.Machine != "remote-1" {
		t.Fatalf("delegate 结果未投影: %+v", ans)
	}
	if len(ans.Artifacts) != 2 {
		t.Fatalf("delegate 产物未投影: %+v", ans.Artifacts)
	}
	if ans.Usage.Known.TotalTokens != 6 || !ans.Usage.Complete() {
		t.Fatalf("delegate 用量不对: %+v", ans.Usage)
	}
}

func TestAnswerRecoverable(t *testing.T) {
	cases := []struct {
		status string
		want   bool
	}{
		{"running", true},
		{"waiting_approval", true},
		{"created", true},
		{"succeeded", false},
		{"failed", false},
		{"cancelled", false},
	}
	for _, tc := range cases {
		col := trace.NewCollector()
		feed(col, "s", trace.EventExecutionResult, trace.ExecutionResult{
			RunID: "r", Status: tc.status, UsageReported: true,
		}.Payload())
		ans, ok := col.Answer("s", "r")
		if !ok {
			t.Fatalf("%s: Answer 未找到", tc.status)
		}
		if ans.Recoverable != tc.want {
			t.Fatalf("%s: Recoverable = %v，want %v", tc.status, ans.Recoverable, tc.want)
		}
	}
}

func TestExecutionResultValidate(t *testing.T) {
	if err := (trace.ExecutionResult{}).Validate(); err == nil {
		t.Fatal("缺 RunID/Status 应拒")
	}
	if err := (trace.ExecutionResult{RunID: "r"}).Validate(); err == nil {
		t.Fatal("缺 Status 应拒")
	}
	if _, err := trace.CostPayload(cost.Event{Kind: "", Amount: 1}); err == nil {
		t.Fatal("空成本种类应拒")
	}
}

type fixedTraceModel struct{}

func (fixedTraceModel) Chat(context.Context, chat.ChatRequest) (chat.ChatResponse, error) {
	return chat.ChatResponse{Content: "ok"}, nil
}

// TestRuntimeEmitsExecutorIdentity 真实 Runtime 事件带执行体/机器身份；
// SessionOptions 覆盖生效。
func TestRuntimeEmitsExecutorIdentity(t *testing.T) {
	col := trace.NewCollector()
	rt, err := runtime.NewEmbedded(runtime.Config{
		Model:           fixedTraceModel{},
		Executor:        "runtime-exec",
		Machine:         "runtime-machine",
		SelectionReason: "cheapest",
		Observer:        col.Sink(),
	})
	if err != nil {
		t.Fatalf("装配 Runtime: %v", err)
	}
	defer func() { _ = rt.Close() }()

	if _, err := rt.Run(context.Background(), "sess-identity", "hi"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	ans, ok := waitAnswer(t, col, "sess-identity", "")
	if !ok {
		t.Fatal("Answer 未找到运行")
	}
	if ans.Executor != "runtime-exec" || ans.Machine != "runtime-machine" || ans.SelectionReason != "cheapest" {
		t.Fatalf("Runtime 身份未进事件: %+v", ans)
	}

	sess, err := rt.NewSession(context.Background(), runtime.SessionOptions{
		ID: "sess-override", Executor: "session-exec", Machine: "session-machine",
		SelectionReason: "session-choice",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Run(context.Background(), "hi"); err != nil {
		t.Fatalf("Session.Run: %v", err)
	}
	ans, ok = waitAnswer(t, col, "sess-override", "")
	if !ok || ans.Executor != "session-exec" || ans.Machine != "session-machine" ||
		ans.SelectionReason != "session-choice" {
		t.Fatalf("会话级身份覆盖未生效: %+v", ans)
	}
}

// waitAnswer 等异步 Observer 把事件转发进 Collector（总线订阅是 goroutine）。
func waitAnswer(t *testing.T, col *trace.Collector, sessionID, runID string) (trace.Answer, bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ans, ok := col.Answer(sessionID, runID); ok {
			return ans, true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return trace.Answer{}, false
}

// TestFromHarnessEvent 外部 Harness Finished 事件 → 统一执行结果；未知用量
// 不补零，基础设施故障按 failed 收口。
func TestFromHarnessEvent(t *testing.T) {
	ev := externalharness.Event{
		Type:      externalharness.EventFinished,
		Execution: "ext-run",
		Attempt:   2,
		Executor:  "codex",
		Machine:   "remote-1",
		Result: delegate.Result{
			Lifecycle:    delegate.LifecycleCompleted,
			Completeness: delegate.CompletenessFull,
			Certainty:    delegate.CertaintyKnown,
			Artifacts:    []string{"art-1"},
		},
		StartedAt: time.Now().Add(-time.Second),
		EndedAt:   time.Now(),
	}
	out := trace.FromHarnessEvent(ev, chat.Usage{TotalTokens: 9}, true)
	if err := out.Validate(); err != nil {
		t.Fatalf("映射结果不合法: %v", err)
	}
	if out.RunID != "ext-run" || out.Executor != "codex" || out.Machine != "remote-1" ||
		out.Status != contract.StatusSucceeded || len(out.Artifacts) != 1 {
		t.Fatalf("映射字段不对: %+v", out)
	}
	// Event 自带 UsageReported 时优先用事件里的数值。
	withUsage := ev
	withUsage.Usage = externalharness.Usage{PromptTokens: 4, CompletionTokens: 1, TotalTokens: 5}
	withUsage.UsageReported = true
	out = trace.FromHarnessEvent(withUsage, chat.Usage{}, false)
	if !out.UsageReported || out.Usage.TotalTokens != 5 {
		t.Fatalf("事件用量未生效: %+v", out)
	}
	// 不知道数值 ⇒ unknown（不能因为 UsageReporting=true 就补零）。
	out = trace.FromHarnessEvent(ev, chat.Usage{}, false)
	if out.UsageReported {
		t.Fatal("未知用量必须标 unreported")
	}
	// 基础设施故障 ⇒ failed。
	ev.Err = errors.New("process did not start")
	out = trace.FromHarnessEvent(ev, chat.Usage{}, false)
	if out.Status != contract.StatusFailed || out.Error == "" {
		t.Fatalf("基础设施故障应按 failed 收口: %+v", out)
	}
}
