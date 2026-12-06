package cluster_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/controlplane"

	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/control"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// clusterBlockingTool 工具执行时发 started 并阻塞，给测试留出投递控制指令的窗口。
type clusterBlockingTool struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newClusterBlockingTool() *clusterBlockingTool {
	return &clusterBlockingTool{started: make(chan struct{}), release: make(chan struct{})}
}

func (b *clusterBlockingTool) handler(ctx context.Context, _ []byte) (string, error) {
	b.once.Do(func() { close(b.started) })
	select {
	case <-b.release:
		return "ok", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func controlCmd(sessionID, id string, typ controlplane.CommandType, gen uint64) controlplane.Command {
	return controlplane.Command{
		ID:                 id,
		Type:               typ,
		Target:             controlplane.CommandTarget{RunID: sessionID},
		ExpectedGeneration: gen,
		Operator:           "operator",
		Basis:              "cluster control test",
	}
}

// TestClusterPauseResumeNotCompletion 集群形态的控制面暂停：
//   - 安全点收敛 res.Paused，任务归还（不 Finish）；
//   - 暂停期间不被空转重领；
//   - Resume 后重新认领走 Loop.Resume（不重复追加任务标题）。
func TestClusterPauseResumeNotCompletion(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	ctrl, err := control.New(control.NewMemStore())
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}
	tool := newClusterBlockingTool()
	c, err := cluster.New(ctx, cluster.Config{
		Model: &fakeModel{errAt: -1, toolName: "slow", final: "恢复后完成"},
		Tools: []pipeline.Tool{{
			Name: "slow", Safe: true, Handler: tool.handler,
		}},
		Control:      ctrl,
		Workers:      1,
		PollInterval: 40 * time.Millisecond,
		LeaseTTL:     5 * time.Second,
		WaitTimeout:  5 * time.Second,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配集群失败: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动集群失败: %v", err)
	}

	const sessionID = "cluster-pause-resume"
	if err := ctrl.Declare(ctx, sessionID, controlplane.FullCommandSupport()); err != nil {
		t.Fatalf("Declare: %v", err)
	}
	if err := c.Submit(ctx, sessionID, "执行慢工具"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	<-tool.started
	dec, err := ctrl.Submit(ctx, control.Request{
		Command: controlCmd(sessionID, "pause-1", controlplane.ActionPause, 1),
	}, control.SubmitOptions{})
	if err != nil {
		t.Fatalf("暂停投递: %v", err)
	}
	if !dec.Accepted() {
		t.Fatalf("暂停未被接受: %+v", dec)
	}
	close(tool.release)

	res, err := c.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待暂停结果: %v", err)
	}
	if !res.Paused || res.Status != contract.StatusRunning || res.ControlCommandID != "pause-1" {
		t.Fatalf("暂停结果不对: %+v", res)
	}
	// 暂停期间不空转重领：结果事件数保持 1。
	time.Sleep(250 * time.Millisecond)
	if n := resultEventCount(t, c, sessionID); n != 1 {
		t.Fatalf("暂停期间结果事件数 = %d，want 1（发生了空转重领）", n)
	}

	state, err := ctrl.State(ctx, sessionID)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	cursor, err := c.ResultCursor(ctx)
	if err != nil {
		t.Fatalf("ResultCursor: %v", err)
	}
	dec, err = ctrl.Submit(ctx, control.Request{
		Command: controlCmd(sessionID, "resume-1", controlplane.ActionResume, state.Epoch),
	}, control.SubmitOptions{})
	if err != nil || !dec.Accepted() {
		t.Fatalf("恢复指令未被接受: dec=%+v err=%v", dec, err)
	}
	res, err = c.WaitSince(ctx, sessionID, cursor)
	if err != nil {
		t.Fatalf("等待恢复结果: %v", err)
	}
	if res.Status != contract.StatusSucceeded || res.Final != "恢复后完成" {
		t.Fatalf("恢复后结果不对: %+v", res)
	}
}
