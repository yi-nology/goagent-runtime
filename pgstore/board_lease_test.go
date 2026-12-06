package pgstore

import (
	"context"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/taskboard"
)

// TestBoardTaskLeaseAlive 配额回收的任务租约判定面：open/claimed/过期/终态
// 四态，时间源与租约铸造同一个可注入时钟。
func TestBoardTaskLeaseAlive(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	now := time.Now()
	board.UseClock(func() time.Time { return now })
	const taskID = "lease-task-1"
	if err := board.Submit(ctx, taskboard.Task{ID: taskID, Title: "任务"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	alive, err := board.TaskLeaseAlive(ctx, taskID)
	if err != nil || alive {
		t.Fatalf("open 任务不应判活: alive=%v err=%v", alive, err)
	}
	claimed, err := board.Claim(ctx, taskID, "agent-a", taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if alive, err = board.TaskLeaseAlive(ctx, taskID); err != nil || !alive {
		t.Fatalf("claimed 任务应判活: alive=%v err=%v", alive, err)
	}
	now = now.Add(2 * time.Minute)
	if alive, err = board.TaskLeaseAlive(ctx, taskID); err != nil || alive {
		t.Fatalf("过期任务应判死: alive=%v err=%v", alive, err)
	}
	claimed2, err := board.Claim(ctx, taskID, "agent-b", taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("接管 Claim: %v", err)
	}
	if claimed2.Lease.Fence <= claimed.Lease.Fence {
		t.Fatalf("接管代次应递增: %d → %d", claimed.Lease.Fence, claimed2.Lease.Fence)
	}
	if err := board.Complete(ctx, taskID, claimed2.Lease.Token); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if alive, err = board.TaskLeaseAlive(ctx, taskID); err != nil || alive {
		t.Fatalf("终态任务不应判活: alive=%v err=%v", alive, err)
	}
}
