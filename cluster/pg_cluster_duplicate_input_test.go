package cluster_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件钉集群形态的一条恢复契约（issue #233）：**崩溃接管 / 失败重试不得把
// 用户输入重复追加进会话历史**。
//
// 判据用「模型实际看到了什么」——不靠内部计数，直接看模型收到的消息面
// （重复追加的用户输入会在这里显形）。

// recordingModel 记录每次模型调用收到的消息，并可在指定次序注入错误或
// 阻塞到 ctx 取消（模拟执行副本在**首 commit 之后**被打断）。
type recordingModel struct {
	mu       sync.Mutex
	requests [][]chat.Message
	calls    int
	// failAt >= 0 时，该序次的模型调用返回错误（-1 = 不注入）。
	failAt int
	// blockAt >= 0 时，该序次的模型调用阻塞到 ctx 取消（-1 = 不阻塞）。
	blockAt int
	// blocked 在 blockAt 次调用进入时报到（= 首 commit 已落）。
	blocked chan struct{}
	// toolName 模型索要的工具名。
	toolName string
}

func (m *recordingModel) Chat(ctx context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	m.requests = append(m.requests, append([]chat.Message(nil), req.Messages...))
	idx := m.calls
	m.calls++
	m.mu.Unlock()
	if m.failAt >= 0 && idx == m.failAt {
		return chat.ChatResponse{}, errors.New("注入的模型错误")
	}
	if m.blockAt >= 0 && idx == m.blockAt {
		if m.blocked != nil {
			close(m.blocked)
		}
		<-ctx.Done()
		return chat.ChatResponse{}, ctx.Err()
	}
	// 历史里已有工具结果 ⇒ 给终答（真实模型的常态）；否则索要工具。
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleTool {
			return chat.ChatResponse{Content: "终答"}, nil
		}
	}
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{
		ID: "call-1", Name: m.toolName, Arguments: "{}",
	}}}, nil
}

func (m *recordingModel) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// maxUserInputCount 任一次模型调用里出现的同名用户输入条数（最大值）。
func (m *recordingModel) maxUserInputCount(input string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	worst := 0
	for _, msgs := range m.requests {
		n := 0
		for _, msg := range msgs {
			if msg.Role == chat.RoleUser && msg.Content == input {
				n++
			}
		}
		if n > worst {
			worst = n
		}
	}
	return worst
}

// sawEmptyUserInput 是否见过**空内容**的用户消息（只读入口写脏会话的形态）。
func (m *recordingModel) sawEmptyUserInput() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msgs := range m.requests {
		for _, msg := range msgs {
			if msg.Role == chat.RoleUser && msg.Content == "" {
				return true
			}
		}
	}
	return false
}

// TestClusterTakeoverDoesNotDuplicateUserInput 崩溃接管**不得**把用户输入
// 重复追加进会话历史（issue #233 的验收场景）。
//
// 现场：副本 A 跑到**首 commit 之后**（工具已施加、快照已写）被打断（等价于
// 进程死 / 租约失格）⇒ 任务归还 ⇒ 副本 B 接管同一任务再跑。旧判据只认「暂停
// 收敛快照」，任何中途已提交的快照都走 Run ⇒ Task.Title 被再追加一遍 ⇒
// 模型看到用户把同一句话说了两遍。
func TestClusterTakeoverDoesNotDuplicateUserInput(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()
	var applied atomic.Int64
	model := &recordingModel{failAt: -1, blockAt: 1, blocked: make(chan struct{}), toolName: "计数器"}

	newCopy := func(m chat.Model, ttl time.Duration) *cluster.Cluster {
		c, err := cluster.New(ctx, cluster.Config{
			Model:        m,
			Tools:        []pipeline.Tool{countingTool("计数器", &applied)},
			Workers:      1,
			LeaseTTL:     ttl,
			PollInterval: 50 * time.Millisecond,
			WaitTimeout:  30 * time.Second,
			Schema:       schema,
		}, dsn)
		if err != nil {
			t.Fatalf("装配副本失败: %v", err)
		}
		return c
	}

	const sessionID = "sess-takeover-dup"
	const input = "数一下库存"

	a := newCopy(model, time.Second)
	if err := a.Submit(ctx, sessionID, input); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatalf("启动副本 A 失败: %v", err)
	}
	// 等第 2 次模型调用进入 —— 它在**首 commit 之后**（工具已施加、快照已写）。
	select {
	case <-model.blocked:
	case <-time.After(20 * time.Second):
		t.Fatal("副本 A 未进入第 2 次模型调用（没走到「首 commit 后被打断」这条路径）")
	}
	// 副本 A 在中途被打断（等价于进程死 / 租约失格）：封口在途。
	if err := a.Close(); err != nil {
		t.Fatalf("关闭副本 A 失败: %v", err)
	}

	// 副本 B 接管（副本 A 的租约到期后可领）。
	b := newCopy(model, 5*time.Second)
	defer b.Close()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("启动副本 B 失败: %v", err)
	}
	res, err := b.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待接管结果失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("接管后应跑通终态，got %s", res.Status)
	}
	if n := model.maxUserInputCount(input); n > 1 {
		t.Fatalf("用户输入被重复追加进会话历史：模型看到 %d 条同名用户输入（want ≤ 1）", n)
	}
}

// TestClusterFailureRetryDoesNotDuplicateUserInput 失败重试**不得**把用户
// 输入重复追加进会话历史（issue #233 的第二条路径）。
//
// 现场：模型调用注入错误 ⇒ 轮次落 failed 快照 ⇒ 任务归还 ⇒ worker 重领同一
// 任务再跑 ⇒ 旧判据走 Run ⇒ Task.Title 被再追加一遍。
func TestClusterFailureRetryDoesNotDuplicateUserInput(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()
	var applied atomic.Int64
	model := &recordingModel{failAt: 1, blockAt: -1, toolName: "计数器"}

	c, err := cluster.New(ctx, cluster.Config{
		Model:        model,
		Tools:        []pipeline.Tool{countingTool("计数器", &applied)},
		Workers:      1,
		LeaseTTL:     3 * time.Second,
		PollInterval: 50 * time.Millisecond,
		WaitTimeout:  30 * time.Second,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 失败: %v", err)
	}

	const sessionID = "sess-fail-retry"
	const input = "数一下库存"
	if err := c.Submit(ctx, sessionID, input); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	if _, err := c.Wait(ctx, sessionID); err != nil {
		t.Fatalf("等待结果失败: %v", err)
	}
	// 判据只钉「输入不重复」与「结果有回执（不悬挂）」——重试的**语义**
	// （继续续跑 vs 报告失败一次）不在本单判据内。
	if n := model.maxUserInputCount(input); n > 1 {
		t.Fatalf("用户输入被重复追加进会话历史：模型看到 %d 条同名用户输入（want ≤ 1）", n)
	}
	if model.callCount() < 2 {
		t.Fatalf("模型调用数 %d < 2：没走到「失败后重领」这条路径", model.callCount())
	}
}
