package cluster_test

// pg_cluster_readybatch_test.go —— ReadyBatch 批量领取形态的 PG 判据
// （runtime#173）。真实 PostgreSQL；无 DSN 显式 skip 写明起法。
//
// 判据：
//   - 批量路径端到端：投递多会话 → worker 经 ClaimReady 认领 → 全部成功，
//     工具各施加恰一次（批量认领不破坏单次执行的判据面）；
//   - 挂起等审批的会话在批量形态下不空转重领（认领后过滤 + 当场归还——
//     与逐条路径「认领前跳过」同一结论，只多一次认领+归还往返）；
//   - ReadyBatch 与 ReconcileTakeover 互斥在装配期 fail-fast（不需要 PG）。

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// TestClusterReadyBatchEndToEnd 批量路径端到端：多会话全成功，工具各施加
// 恰一次（ClaimReady 的认领仍是单套判据：令牌铸造、原子赢家）。
func TestClusterReadyBatchEndToEnd(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	c, err := cluster.New(ctx, cluster.Config{
		Model:       &fakeModel{errAt: -1, toolName: "计数器", final: "完成"},
		Tools:       []pipeline.Tool{countingTool("计数器", &applied)},
		Workers:     2,
		PollInterval: 40 * time.Millisecond,
		LeaseTTL:    5 * time.Second,
		WaitTimeout:  5 * time.Second,
		ReadyBatch:  4,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 池失败: %v", err)
	}

	const sessions = 3
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("batch-e2e-%d", i)
		if err := c.Submit(ctx, id, "数一下"); err != nil {
			t.Fatalf("投递 %s 失败: %v", id, err)
		}
	}
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("batch-e2e-%d", i)
		res, err := c.Wait(ctx, id)
		if err != nil {
			t.Fatalf("Wait %s 失败: %v", id, err)
		}
		if res.Status != "succeeded" {
			t.Fatalf("%s 状态不对: %s", id, res.Status)
		}
	}
	if got := applied.Load(); got != sessions {
		t.Fatalf("工具施加次数不对：got=%d want=%d（批量认领不得重复执行）", got, sessions)
	}
}

// TestClusterReadyBatchSuspensionNotReexecuted 挂起会话在批量形态下不空转
// 重领：认领后过滤 + 当场归还，等待决策期间 result 事件不增加（与逐条
// 路径同一结论——「Run → waiting → Release → Run」的风暴不得回来）。
func TestClusterReadyBatchSuspensionNotReexecuted(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	c, err := cluster.New(ctx, cluster.Config{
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
		ReadyBatch:   4,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 池失败: %v", err)
	}

	const sessionID = "batch-suspend-1"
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

	// 再等几个轮询周期：批量路径必须把挂起会话的认领当场归还，
	// 不能空转重领（重领的可见形态就是重复回传结果）。
	time.Sleep(6 * 40 * time.Millisecond)
	if got := resultEventCount(t, c, sessionID); got != 1 {
		t.Fatalf("挂起会话被重复领取/重复回传结果: result 事件 %d 条", got)
	}
	if got := applied.Load(); got != 0 {
		t.Fatalf("挂起前不应施加工具: %d", got)
	}
	// 归还必须真的发生：任务回到 open、无租约（落选认领不许滞留在本机名下
	// ——不归还的话任务要等 TTL 过期才能被别的副本领走）。
	task := boardTask(t, c, sessionID)
	if task.State != taskboard.StateOpen || task.Owner != "" || task.Lease.Token != "" {
		t.Fatalf("落选认领应被归还为 open: %+v", task)
	}
}

// TestClusterReadyBatchTakeoverGateRejected 互斥判据（不需要 PG，装配期
// fail-fast）：对账闸要求认领**前**问宿主，批量认领做不到先问后领。
func TestClusterReadyBatchTakeoverGateRejected(t *testing.T) {
	_, err := cluster.New(context.Background(), cluster.Config{
		Model:             &fakeModel{errAt: -1, toolName: "t", final: "f"},
		ReadyBatch:        4,
		ReconcileTakeover: func(context.Context, taskboard.Task) (bool, error) { return true, nil },
	}, "postgres://placeholder:placeholder@localhost:1/none?sslmode=disable")
	if err == nil {
		t.Fatal("ReadyBatch 与 ReconcileTakeover 并存应在装配期被拒")
	}
}
