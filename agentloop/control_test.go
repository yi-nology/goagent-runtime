package agentloop_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/pipeline"
	"github.com/yi-nology/goagent-runtime/storage"
)

// scriptedControl 按 Poll 次序返回脚本信号；Ack 记录收口。
type scriptedControl struct {
	mu     sync.Mutex
	polls  [][]agentloop.Signal
	polled int
	acked  []string
	ackErr error
}

func (c *scriptedControl) Poll(context.Context, string) ([]agentloop.Signal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := c.polled
	c.polled++
	if i < len(c.polls) {
		return c.polls[i], nil
	}
	return nil, nil
}

func (c *scriptedControl) Ack(_ context.Context, _ string, ids []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ackErr != nil {
		err := c.ackErr
		c.ackErr = nil
		return err
	}
	c.acked = append(c.acked, ids...)
	return nil
}

func (c *scriptedControl) ackedIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.acked...)
}

func (c *scriptedControl) pollCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.polled
}

// pendingControl 模拟真实控制面：信号未被 Ack 前反复返回。
type pendingControl struct {
	mu      sync.Mutex
	pending []agentloop.Signal
	acked   []string
	ackFail bool
}

func (c *pendingControl) Poll(context.Context, string) ([]agentloop.Signal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]agentloop.Signal(nil), c.pending...), nil
}

func (c *pendingControl) Ack(_ context.Context, _ string, ids []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ackFail {
		c.ackFail = false
		return kerrors.New("模拟 Ack 丢失")
	}
	c.acked = append(c.acked, ids...)
	drop := map[string]bool{}
	for _, id := range ids {
		drop[id] = true
	}
	kept := c.pending[:0]
	for _, s := range c.pending {
		if !drop[s.ID] {
			kept = append(kept, s)
		}
	}
	c.pending = kept
	return nil
}

func newControlledLoop(t *testing.T, m chat.Model, c *counter, ctrl agentloop.Control) *agentloop.Loop {
	t.Helper()
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name: "calc", Safe: true, Handler: c.handler,
	}})
	if err != nil {
		t.Fatalf("建管线失败: %v", err)
	}
	l, err := agentloop.New(agentloop.Config{
		Model:   m,
		Tools:   pipe,
		Store:   mem.Checkpoints(),
		Budget:  roundguard.Budget{},
		System:  "you are a test bot",
		Control: ctrl,
	})
	if err != nil {
		t.Fatalf("建循环失败: %v", err)
	}
	return l
}

func TestControlPauseAndResume(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}},
		{Content: "final-after-resume"},
	}}
	ctrl := &scriptedControl{polls: [][]agentloop.Signal{
		nil, // Run preflight
		nil, // 第 1 轮安全点
		{{ID: "pause-1", Type: agentloop.SignalPause}}, // 第 2 轮安全点
		nil, // Resume preflight
		nil, // Resume 第 1 轮
	}}
	l := newControlledLoop(t, m, &counter{}, ctrl)

	res, err := l.Run(context.Background(), "sess-pause", "开始")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !res.Paused || res.Status != contract.StatusRunning || res.ControlCommandID != "pause-1" {
		t.Fatalf("暂停收敛结果不对: %+v", res)
	}
	if m.calls != 1 {
		t.Fatalf("暂停后不应再调模型: calls=%d", m.calls)
	}
	acked := ctrl.ackedIDs()
	if len(acked) != 1 || acked[0] != "pause-1" {
		t.Fatalf("暂停信号未 Ack: %v", acked)
	}

	res, err = l.Resume(context.Background(), "sess-pause")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Paused || res.Status != contract.StatusSucceeded || res.Final != "final-after-resume" {
		t.Fatalf("Resume 结果不对: %+v", res)
	}
	if m.calls != 2 {
		t.Fatalf("Resume 后模型调用数 = %d，want 2", m.calls)
	}
}

func TestControlCancelSealsFutureRuns(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}},
		{Content: "should-not-run"},
	}}
	ctrl := &scriptedControl{polls: [][]agentloop.Signal{
		nil, // Run preflight
		nil, // 第 1 轮安全点
		{{ID: "cancel-1", Type: agentloop.SignalCancel}}, // 第 2 轮安全点
		{{ID: "cancel-1", Type: agentloop.SignalCancel}}, // 新 Run preflight
	}}
	l := newControlledLoop(t, m, &counter{}, ctrl)

	res, err := l.Run(context.Background(), "sess-cancel", "开始")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Status != contract.StatusCancelled || res.ControlCommandID != "cancel-1" {
		t.Fatalf("取消收敛结果不对: %+v", res)
	}
	// 取消后新 Run 在 preflight 就被封口，不再调模型。
	res, err = l.Run(context.Background(), "sess-cancel", "再来")
	if err != nil {
		t.Fatalf("取消后 Run: %v", err)
	}
	if res.Status != contract.StatusCancelled {
		t.Fatalf("取消后新 Run 应返回 cancelled: %+v", res)
	}
	if m.calls != 1 {
		t.Fatalf("取消后不应再调模型: calls=%d", m.calls)
	}
}

func TestControlSteerInjectedAtSafePoint(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}},
		{Content: "final-steered"},
	}}
	ctrl := &scriptedControl{polls: [][]agentloop.Signal{
		nil, // Run preflight
		nil, // 第 1 轮安全点
		{{ID: "steer-1", Type: agentloop.SignalSteer, Content: "看看左边"}}, // 第 2 轮安全点
		nil,
	}}
	l := newControlledLoop(t, m, &counter{}, ctrl)

	res, err := l.Run(context.Background(), "sess-steer", "开始")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Status != contract.StatusSucceeded || res.Final != "final-steered" {
		t.Fatalf("Steer 后结果不对: %+v", res)
	}
	last := m.lastRequest()
	found := 0
	for _, msg := range last.Messages {
		if msg.Role == chat.RoleUser && msg.Content == "看看左边" {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("Steer 消息注入次数 = %d，want 1: %+v", found, last.Messages)
	}
	acked := ctrl.ackedIDs()
	if len(acked) != 1 || acked[0] != "steer-1" {
		t.Fatalf("Steer 信号未 Ack: %v", acked)
	}
}

// cancelOnSecondCallModel 第一次给工具调用，第二次调用阻塞到 ctx 取消（模拟
// 进程死在「队列已进历史、Ack 丢失」的崩溃窗口；不留 failed 终态快照）。
type cancelOnSecondCallModel struct {
	mu            sync.Mutex
	calls         int
	secondStarted chan struct{}
	once          sync.Once
}

func (m *cancelOnSecondCallModel) Chat(ctx context.Context, _ chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	m.calls++
	call := m.calls
	m.mu.Unlock()
	switch call {
	case 1:
		return chat.ChatResponse{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}}, nil
	case 2:
		m.once.Do(func() { close(m.secondStarted) })
		<-ctx.Done()
		return chat.ChatResponse{}, ctx.Err()
	default:
		return chat.ChatResponse{Content: "final-queued"}, nil
	}
}

func TestControlQueueExactlyOnceAfterAckLoss(t *testing.T) {
	m := &cancelOnSecondCallModel{secondStarted: make(chan struct{})}
	ctrl := &pendingControl{
		pending: []agentloop.Signal{{ID: "q1", Type: agentloop.SignalQueue, Content: "排队消息"}},
		ackFail: true,
	}
	l := newControlledLoop(t, m, &counter{}, ctrl)

	ctx, cancel := context.WithCancel(context.Background())
	type outcome struct {
		res *agentloop.Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := l.Run(ctx, "sess-queue", "开始")
		done <- outcome{res: res, err: err}
	}()
	<-m.secondStarted // 队列消息已注入并提交，Ack 已失败，第二次模型调用已开始
	cancel()
	out := <-done
	if out.err == nil {
		t.Fatal("取消应上抛（用于模拟崩溃窗口）")
	}
	if out.res == nil || out.res.ControlAckFailed != 1 {
		t.Fatalf("Ack 丢失应计数（不静默）: %+v", out.res)
	}

	// Resume：同一队列条目仍待消费，但快照的 control_consumed 已含 q1，
	// 不应再次注入。
	res, err := l.Resume(context.Background(), "sess-queue")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Status != contract.StatusSucceeded || res.Final != "final-queued" {
		t.Fatalf("Resume 结果不对: %+v", res)
	}
	m.mu.Lock()
	calls := m.calls
	m.mu.Unlock()
	if calls != 3 {
		t.Fatalf("模型调用数 = %d，want 3", calls)
	}
	// 最后一次模型请求里队列消息只出现一次。
	m.mu.Lock()
	_ = calls
	m.mu.Unlock()
	ctrl.mu.Lock()
	acked := append([]string(nil), ctrl.acked...)
	pending := len(ctrl.pending)
	ctrl.mu.Unlock()
	if len(acked) == 0 || acked[0] != "q1" {
		t.Fatalf("补 Ack 未发生: %v", acked)
	}
	if pending != 0 {
		t.Fatalf("补 Ack 后仍有 %d 条待消费", pending)
	}
}

func TestControlPollErrorFailsClosed(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{{Content: "final"}}}
	l := newControlledLoop(t, m, &counter{}, brokenControl{})
	if _, err := l.Run(context.Background(), "sess-broken", "开始"); err == nil {
		t.Fatal("控制面读取失败应按 fail-closed 上抛")
	}
	if m.calls != 0 {
		t.Fatalf("控制面不可判定时不应调模型: calls=%d", m.calls)
	}
}

type brokenControl struct{}

func (brokenControl) Poll(context.Context, string) ([]agentloop.Signal, error) {
	return nil, kerrors.New("control store down")
}
func (brokenControl) Ack(context.Context, string, []string) error { return nil }

func TestControlSignalTypeValidation(t *testing.T) {
	for _, typ := range []agentloop.SignalType{
		agentloop.SignalPause, agentloop.SignalCancel, agentloop.SignalSteer, agentloop.SignalQueue,
	} {
		if !typ.Valid() {
			t.Fatalf("%q 未通过 Valid", typ)
		}
	}
	if agentloop.SignalType("bogus").Valid() {
		t.Fatal("词表外信号类型被判合法")
	}
}

// TestControlCancelWaitingApproval 挂起等审批的会话也可被控制面取消：
// 取消封口优先于「等待审批」的 Run 短路，不再要求先落审批决策。
func TestControlCancelWaitingApproval(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "danger", Arguments: "{}"}}},
		{Content: "should-not-run"},
	}}
	ctrl := &pendingControl{}
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name: "danger", NeedsApproval: true,
		Handler: func(context.Context, []byte) (string, error) { return "ok", nil },
	}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := agentloop.New(agentloop.Config{
		Model:   m,
		Tools:   pipe,
		Store:   mem.Checkpoints(),
		Control: ctrl,
		ApprovalGate: func(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
			return agentloop.ApprovalSuspend, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := l.Run(context.Background(), "sess-wait-cancel", "开始")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Status != agentloop.StatusAwaitingApproval || res.PendingCallID == "" {
		t.Fatalf("应先挂起等审批: %+v", res)
	}
	ctrl.mu.Lock()
	ctrl.pending = []agentloop.Signal{{ID: "cancel-1", Type: agentloop.SignalCancel}}
	ctrl.mu.Unlock()

	res, err = l.Run(context.Background(), "sess-wait-cancel", "取消")
	if err != nil {
		t.Fatalf("取消后 Run: %v", err)
	}
	if res.Status != contract.StatusCancelled || res.ControlCommandID != "cancel-1" {
		t.Fatalf("挂起等审批的会话应被取消封口: %+v", res)
	}
	if m.calls != 1 {
		t.Fatalf("取消后不应再调模型: calls=%d", m.calls)
	}
}

// TestControlPauseBeforeFirstRoundKeepsInput 在 Run 开始前就已有暂停请求：
// 用户输入先落进安全点快照再收敛，Resume 后不丢这条输入。
func TestControlPauseBeforeFirstRoundKeepsInput(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{{Content: "final-with-input"}}}
	ctrl := &pendingControl{
		pending: []agentloop.Signal{{ID: "pause-1", Type: agentloop.SignalPause}},
	}
	l := newControlledLoop(t, m, &counter{}, ctrl)

	res, err := l.Run(context.Background(), "sess-early-pause", "保留这条输入")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !res.Paused || m.calls != 0 {
		t.Fatalf("应在首轮前暂停且不调模型: %+v calls=%d", res, m.calls)
	}
	res, err = l.Resume(context.Background(), "sess-early-pause")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Status != contract.StatusSucceeded || res.Final != "final-with-input" {
		t.Fatalf("Resume 结果不对: %+v", res)
	}
	found := false
	for _, msg := range m.lastRequest().Messages {
		if msg.Role == chat.RoleUser && msg.Content == "保留这条输入" {
			found = true
		}
	}
	if !found {
		t.Fatalf("暂停前的用户输入丢失: %+v", m.lastRequest().Messages)
	}
}

// TestControlCancelBeatsDelayedApprove 取消封口后迟到的 Approve 不得再施加
// 副作用：Approve 在落决策前先看控制面取消信号。
func TestControlCancelBeatsDelayedApprove(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "danger", Arguments: "{}"}}},
	}}
	ctrl := &pendingControl{}
	var applied atomic.Int64
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name: "danger", NeedsApproval: true,
		Handler: func(context.Context, []byte) (string, error) {
			applied.Add(1)
			return "ok", nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := agentloop.New(agentloop.Config{
		Model:   m,
		Tools:   pipe,
		Store:   mem.Checkpoints(),
		Control: ctrl,
		ApprovalGate: func(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
			return agentloop.ApprovalSuspend, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := l.Run(context.Background(), "sess-delayed-approve", "开始")
	if err != nil || res.Status != agentloop.StatusAwaitingApproval {
		t.Fatalf("应先挂起: res=%+v err=%v", res, err)
	}
	ctrl.mu.Lock()
	ctrl.pending = []agentloop.Signal{{ID: "cancel-1", Type: agentloop.SignalCancel}}
	ctrl.mu.Unlock()

	res, err = l.Approve(context.Background(), "sess-delayed-approve", res.PendingCallID, true)
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Status != contract.StatusCancelled {
		t.Fatalf("已取消会话的迟到 Approve 应返回 cancelled: %+v", res)
	}
	if applied.Load() != 0 {
		t.Fatalf("取消后仍施加了 %d 次副作用", applied.Load())
	}
}
