package cluster_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件是 #81/#84 集群断点的回归证据：
//
//   - 挂起等审批 ≠ 完成：任务不得被 Finish，lease 归还，worker 不空转重领；
//   - Cluster.Approve 认领 → Loop.Approve → 结果回传与收场同事务；
//   - 两个副本并发审批只有一个赢家，副作用恰一次。

const approvalToolName = "审批工具"

// approvalSuspendingGate 第一次遇到需要审批的工具就挂起（模拟外部离线审批）。
func approvalSuspendingGate(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
	return agentloop.ApprovalSuspend, nil
}

func newApprovalCluster(t *testing.T, dsn, schema string, applied *atomic.Int64) *cluster.Cluster {
	t.Helper()
	c, err := cluster.New(context.Background(), cluster.Config{
		Model: &fakeModel{errAt: -1, toolName: approvalToolName, final: "审批后完成"},
		Tools: []pipeline.Tool{{
			Name:          approvalToolName,
			NeedsApproval: true,
			Handler: func(context.Context, []byte) (string, error) {
				applied.Add(1)
				return "ok", nil
			},
		}},
		ApprovalGate: approvalSuspendingGate,
		Workers:      2,
		PollInterval: 40 * time.Millisecond,
		LeaseTTL:     5 * time.Second,
		WaitTimeout:  5 * time.Second,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配集群失败: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("启动集群失败: %v", err)
	}
	return c
}

func boardTask(t *testing.T, c *cluster.Cluster, sessionID string) taskboard.Task {
	t.Helper()
	tasks, err := c.Board().List(context.Background())
	if err != nil {
		t.Fatalf("读任务板失败: %v", err)
	}
	for _, task := range tasks {
		if string(task.ID) == sessionID {
			return task
		}
	}
	t.Fatalf("任务板上没有会话 %s: %+v", sessionID, tasks)
	return taskboard.Task{}
}

// resultEventCount 统计某会话的 session.result 事件数（判定空转重领用）。
func resultEventCount(t *testing.T, c *cluster.Cluster, sessionID string) int {
	t.Helper()
	evs, err := c.Events().ListAfter(context.Background(), 0, 500)
	if err != nil {
		t.Fatalf("读事件面失败: %v", err)
	}
	count := 0
	for _, ev := range evs {
		if ev.SessionID == sessionID && ev.Type == cluster.ResultEventType {
			count++
		}
	}
	return count
}

func TestClusterSuspensionIsNotCompletion(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()
	var applied atomic.Int64
	c := newApprovalCluster(t, dsn, schema, &applied)

	const sessionID = "approval-session-1"
	if err := c.Submit(ctx, sessionID, "执行需要审批的变动"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	res, err := c.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待挂起结果失败: %v", err)
	}
	if res.Status != agentloop.StatusAwaitingApproval {
		t.Fatalf("状态不是 waiting_approval: %s", res.Status)
	}
	if res.PendingCallID == "" {
		t.Fatalf("挂起结果缺少 PendingCallID（恢复锚点）")
	}
	callID := res.PendingCallID
	// 只读恢复入口：即使挂起结果事件丢失，也能取回 PendingCallID。
	pending, err := c.Pending(ctx, sessionID)
	if err != nil {
		t.Fatalf("读挂起态失败: %v", err)
	}
	if pending.Status != agentloop.StatusAwaitingApproval || pending.PendingCallID != callID {
		t.Fatalf("Pending 读回的锚点不对: %+v", pending)
	}
	// 挂起 ≠ 完成：任务不能是 done，租约必须已归还。
	task := boardTask(t, c, sessionID)
	if task.State == taskboard.StateDone {
		t.Fatalf("挂起的任务被误标完成: %+v", task)
	}
	if task.State != taskboard.StateOpen || task.Owner != "" || task.Lease.Token != "" {
		t.Fatalf("挂起后任务应归还为 open 且无租约: %+v", task)
	}
	if applied.Load() != 0 {
		t.Fatalf("挂起前不应施加工具: %d", applied.Load())
	}
	// 再等几个轮询周期：claimReadyTask 必须跳过 waiting 会话，不能空转重领。
	time.Sleep(4 * 40 * time.Millisecond)
	if got := resultEventCount(t, c, sessionID); got != 1 {
		t.Fatalf("挂起会话被重复领取/重复回传结果: result 事件 %d 条", got)
	}

	// 陈旧 callID：拒绝落决策，任务归还，仍可重试。
	if _, err := c.Approve(ctx, sessionID, "wrong-call-id", true); err == nil {
		t.Fatalf("错误 callID 必须被拒")
	}
	if applied.Load() != 0 {
		t.Fatalf("错误 callID 不得施加副作用: %d", applied.Load())
	}
	if task := boardTask(t, c, sessionID); task.State != taskboard.StateOpen {
		t.Fatalf("拒绝决策后任务应归还 open: %+v", task)
	}

	// 正确决策：结果经事件面回传 + 任务收场同事务。
	cursor, err := c.ResultCursor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err = c.Approve(ctx, sessionID, callID, true)
	if err != nil {
		t.Fatalf("审批失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded || res.Final != "审批后完成" {
		t.Fatalf("审批后结果不对: %+v", res)
	}
	if applied.Load() != 1 {
		t.Fatalf("工具应恰施加一次: %d", applied.Load())
	}
	waited, err := c.WaitSince(ctx, sessionID, cursor)
	if err != nil {
		t.Fatalf("审批结果没有经事件面回传: %v", err)
	}
	if waited.Status != contract.StatusSucceeded {
		t.Fatalf("事件面回传状态不对: %s", waited.Status)
	}
	if task := boardTask(t, c, sessionID); task.State != taskboard.StateDone {
		t.Fatalf("审批完成后任务应为 done: %+v", task)
	}
	if _, err := c.Pending(ctx, sessionID); err == nil {
		t.Fatalf("已完成会话不应再报挂起态")
	}
	// 重复审批：任务已终结，认领即被拒。
	if _, err := c.Approve(ctx, sessionID, callID, true); !errors.Is(err, taskboard.ErrTerminal) {
		t.Fatalf("重复审批应报 ErrTerminal: %v", err)
	}
	if applied.Load() != 1 {
		t.Fatalf("重复审批不得重复施加: %d", applied.Load())
	}
}

func TestClusterConcurrentApproveSingleWinner(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()
	var applied atomic.Int64
	c1 := newApprovalCluster(t, dsn, schema, &applied)
	c2 := newApprovalCluster(t, dsn, schema, &applied)

	const sessionID = "approval-session-race"
	if err := c1.Submit(ctx, sessionID, "并发审批"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	res, err := c1.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待挂起结果失败: %v", err)
	}
	if res.Status != agentloop.StatusAwaitingApproval || res.PendingCallID == "" {
		t.Fatalf("没有进入挂起态: %+v", res)
	}

	type outcome struct {
		res *agentloop.Result
		err error
	}
	out := make(chan outcome, 2)
	for _, c := range []*cluster.Cluster{c1, c2} {
		c := c
		go func() {
			r, e := c.Approve(context.Background(), sessionID, res.PendingCallID, true)
			out <- outcome{res: r, err: e}
		}()
	}
	var okCount, errCount int
	for i := 0; i < 2; i++ {
		got := <-out
		if got.err == nil {
			okCount++
			if got.res.Status != contract.StatusSucceeded {
				t.Fatalf("赢家状态不对: %+v", got.res)
			}
			continue
		}
		errCount++
		if !errors.Is(got.err, taskboard.ErrTaken) && !errors.Is(got.err, taskboard.ErrTerminal) {
			t.Fatalf("输家错误应可判（ErrTaken/ErrTerminal）: %v", got.err)
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("并发审批必须单赢家: ok=%d err=%d", okCount, errCount)
	}
	if applied.Load() != 1 {
		t.Fatalf("并发审批的副作用应恰一次: %d", applied.Load())
	}
	if task := boardTask(t, c1, sessionID); task.State != taskboard.StateDone {
		t.Fatalf("最终任务状态不是 done: %+v", task)
	}
}
