package agentloop_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/oagentkit/agent/roundguard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/pipeline"
	"github.com/yi-nology/goagent-runtime/storage"
)

// 本文件钉两条契约（issue #234 / #233）：

//   - 工具事件配对：EventToolCall（执行前，参数完整）+ EventToolResult
//     （执行后，outcome + 内容），两侧用 call_id 配对。**异步审批路径**
//     此前违反这条契约（批准只有收口没有创建；拒绝发错事件类型）。
//   - 「本轮用户输入是否已 commit 进历史」的判据（InputCommitted）：
//     崩溃接管 / 失败重试的分派依据。

// newEventGatedLoop 装配带审批闸 + 事件捕获的循环（异步审批路径专用）。
func newEventGatedLoop(t *testing.T, m chat.Model, c *counter, em *captureEmitter,
	gate func(context.Context, string, chat.ToolCall) (agentloop.Approval, error)) (*agentloop.Loop, *storage.Mem) {
	t.Helper()
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name: "calc", Safe: true, Handler: c.handler, NeedsApproval: true,
	}})
	if err != nil {
		t.Fatalf("建管线失败: %v", err)
	}
	l, err := agentloop.New(agentloop.Config{
		Model: m, Tools: pipe, Store: mem.Checkpoints(),
		Budget: roundguard.Budget{MaxRounds: 4}, ApprovalGate: gate, Emitter: em,
	})
	if err != nil {
		t.Fatalf("建循环失败: %v", err)
	}
	return l, mem
}

// TestApprovalAsyncToolEventPairing 异步审批**批准**路径的事件配对：
// 执行前必须有一条 EventToolCall（call_id + tool + args），执行后有一条
// EventToolResult（call_id + tool + outcome + content），且发射序为
// 「创建 → 收口」。
//
// 回归钉：此前异步批准路径**只发收口事件**（Tools.Execute 之前没有任何
// EventToolCall）⇒ 宿主 SSE 工具卡缺「卡创建（含参数）」这一半。
func TestApprovalAsyncToolEventPairing(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: `{"x":1}`}}},
		{Content: "审批后终答"},
	}}
	c := &counter{}
	em := &captureEmitter{}
	g := &approvalGateSpy{decision: agentloop.ApprovalSuspend}
	l, _ := newEventGatedLoop(t, m, c, em, g.gate)

	res, err := l.Run(context.Background(), "sess-async-approve", "开始")
	if err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	if res.Status != agentloop.StatusAwaitingApproval || res.PendingCallID != "call-1" {
		t.Fatalf("应挂起在 call-1，got %+v", res)
	}
	if _, err := l.Approve(context.Background(), "sess-async-approve", "call-1", true); err != nil {
		t.Fatalf("Approve 失败: %v", err)
	}
	if c.count() != 1 {
		t.Fatalf("批准后工具应执行 1 次，got %d", c.count())
	}

	calls := em.payloadsOf(agentloop.EventToolCall)
	if len(calls) != 1 {
		t.Fatalf("应恰好 1 条 tool_call（执行前请求事件），got %d", len(calls))
	}
	p := calls[0]
	if p["call_id"] != "call-1" || p["tool"] != "calc" || p["args"] != `{"x":1}` {
		t.Fatalf("tool_call 载荷应为 call_id+tool+args，got %v", p)
	}
	results := em.payloadsOf(agentloop.EventToolResult)
	if len(results) != 1 {
		t.Fatalf("应恰好 1 条 tool_result（执行后收口事件），got %d", len(results))
	}
	rp := results[0]
	if rp["call_id"] != "call-1" || rp["tool"] != "calc" || rp["outcome"] != "applied" {
		t.Fatalf("tool_result 载荷应为 call_id+tool+outcome，got %v", rp)
	}
	// 发射序：同一 call_id 的 tool_call 必须先于 tool_result。
	em.mu.Lock()
	var seq []string
	for _, e := range em.events {
		if e.typ == agentloop.EventToolCall || e.typ == agentloop.EventToolResult {
			seq = append(seq, e.typ)
		}
	}
	em.mu.Unlock()
	if len(seq) != 2 || seq[0] != agentloop.EventToolCall || seq[1] != agentloop.EventToolResult {
		t.Fatalf("发射序应为 tool_call → tool_result，got %v", seq)
	}
}

// TestApprovalAsyncDenyEmitsResultEvent 异步审批**拒绝**路径的事件形态：
// 拒绝是「执行后收口」⇒ 发 EventToolResult（call_id + tool +
// outcome=approval_denied + content），**不发** EventToolCall。
//
// 回归钉：此前这里发的是 EventToolCall（执行前事件）却塞着收口事件的
// outcome 键 ⇒ 宿主侧「有创建无收口」且键错位，卡片永不闭合。
// 形态与 drive 内联路径的拒绝分支逐字一致。
func TestApprovalAsyncDenyEmitsResultEvent(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}},
		{Content: "拒绝后改道终答"},
	}}
	c := &counter{}
	em := &captureEmitter{}
	g := &approvalGateSpy{decision: agentloop.ApprovalSuspend}
	l, _ := newEventGatedLoop(t, m, c, em, g.gate)

	if _, err := l.Run(context.Background(), "sess-async-deny", "开始"); err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	if _, err := l.Approve(context.Background(), "sess-async-deny", "call-1", false); err != nil {
		t.Fatalf("Approve 失败: %v", err)
	}
	if c.count() != 0 {
		t.Fatalf("拒绝后副作用不得施加，got %d", c.count())
	}
	if calls := em.payloadsOf(agentloop.EventToolCall); len(calls) != 0 {
		t.Fatalf("拒绝路径不得发 tool_call（执行前事件），got %d", len(calls))
	}
	results := em.payloadsOf(agentloop.EventToolResult)
	if len(results) != 1 {
		t.Fatalf("应恰好 1 条 tool_result，got %d", len(results))
	}
	rp := results[0]
	if rp["call_id"] != "call-1" || rp["tool"] != "calc" || rp["outcome"] != "approval_denied" {
		t.Fatalf("tool_result 载荷应为 call_id+tool+outcome=approval_denied，got %v", rp)
	}
	content, _ := rp["content"].(string)
	if !strings.Contains(content, "审批拒绝") {
		t.Fatalf("tool_result 应带拒绝观察内容，got %v", rp["content"])
	}
}
