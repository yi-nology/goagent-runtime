package trace_test

import (
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/trace"
)

// TestUsageUnknownVsReportedZero #87：未上报用量必须与「上报了 0」可区分。
func TestUsageUnknownVsReportedZero(t *testing.T) {
	col := trace.NewCollector()
	at := time.Now()
	round := func(run string, n int, usage map[string]any) {
		payload := map[string]any{"run_id": run, "round": n}
		if usage != nil {
			payload["usage"] = usage
		}
		col.Handle(eventbus.Event{
			SessionID: "sess-usage", Type: agentloop.EventRoundStart,
			Payload: payload, OccurredAt: at,
		})
	}
	// run-1：第 1 轮未上报；第 2 轮上报零（真零）。
	round("run-1", 1, nil)
	round("run-1", 2, map[string]any{
		"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
	})
	// run-2：第 1 轮上报 15。
	round("run-2", 1, map[string]any{
		"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15,
	})

	sum := col.UsageSummary("sess-usage")
	if sum.UnknownTurns != 1 {
		t.Fatalf("未上报轮次 = %d，want 1（不能补零）", sum.UnknownTurns)
	}
	if sum.ReportedTurns != 2 {
		t.Fatalf("已上报轮次 = %d，want 2（含上报零）", sum.ReportedTurns)
	}
	if sum.Known.TotalTokens != 15 {
		t.Fatalf("已知合计 = %d，want 15", sum.Known.TotalTokens)
	}
	if sum.Complete() {
		t.Fatal("存在未上报轮次时 Complete 必须为 false")
	}
	// 旧入口只返回已知合计（未上报不计入）。
	if got := col.Usage("sess-usage"); got.TotalTokens != 15 {
		t.Fatalf("Usage 已知合计 = %+v", got)
	}
	// 层级里逐轮可辨：第 1 轮 unknown，第 2 轮 reported-zero。
	sess, ok := col.Session("sess-usage")
	if !ok || len(sess.Runs) != 2 {
		t.Fatalf("会话层级不对: %+v ok=%v", sess, ok)
	}
	run1 := sess.Runs[0]
	if len(run1.Turns) != 2 {
		t.Fatalf("run-1 回合数不对: %+v", run1.Turns)
	}
	if run1.Turns[0].UsageReported {
		t.Fatal("第 1 轮未上报却标成已上报")
	}
	if !run1.Turns[1].UsageReported {
		t.Fatal("第 2 轮上报零却标成未上报")
	}
	if run1.UsageUnknownTurns != 1 || run1.UsageReportedTurns != 1 {
		t.Fatalf("run-1 计数不对: %+v", run1)
	}
}

// TestUsageAllReportedComplete 全上报（即使全零）⇒ Complete。
func TestUsageAllReportedComplete(t *testing.T) {
	col := trace.NewCollector()
	col.Handle(eventbus.Event{
		SessionID: "s", Type: agentloop.EventRoundStart,
		Payload: map[string]any{
			"run_id": "r", "round": 1,
			"usage": map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
		},
		OccurredAt: time.Now(),
	})
	sum := col.UsageSummary("s")
	if !sum.Complete() || sum.ReportedTurns != 1 || sum.UnknownTurns != 0 {
		t.Fatalf("全上报（零）应 Complete: %+v", sum)
	}
}
