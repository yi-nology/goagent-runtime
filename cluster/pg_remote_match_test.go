package cluster_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/controlplane"
	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/runner"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// prefixedCounterModel 每个执行机用自己的工具调用 ID 前缀：默认幂等键就是
// callID，跨会话共用 call-1 会被副作用闸判成 replay（测试跨机匹配时两机
// 各跑一单，必须用不同动作身份）。
type prefixedCounterModel struct {
	prefix string
	tool   string
	final  string
	mu     sync.Mutex
	calls  int
}

func (m *prefixedCounterModel) Chat(_ context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	n := m.calls + 1
	m.calls++
	m.mu.Unlock()
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleTool {
			return chat.ChatResponse{Content: m.final}, nil
		}
	}
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{
		ID: fmt.Sprintf("%s-call-%d", m.prefix, n), Name: m.tool, Arguments: "{}",
	}}}, nil
}

// TestRemoteCapabilityMatching 拉取式能力匹配：任务要求由宿主从 Task 元数据
// 解出，执行机用 kernel runner.Match 判是否接单；能力/隔离/区域/工作区亲和
// 不匹配的任务留给能匹配的执行机。
func TestRemoteCapabilityMatching(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	wsGpu := artifact.WorkspaceRef{ID: "ws-gpu", Scope: "run", Owner: "owner"}
	gpuDesc := runner.Descriptor{
		ID:           "rm-gpu",
		Capabilities: []delegate.Capability{"gpu"},
		Isolation:    backend.IsolationContainer,
		Regions:      []string{"cn"},
		Workspaces:   []artifact.WorkspaceRef{wsGpu},
		Commands:     controlplane.CommandSupport{Pause: true},
		Capacity:     runner.Resources{Slots: 1, CPU: 4},
	}
	cpuDesc := runner.Descriptor{
		ID:           "rm-cpu",
		Capabilities: []delegate.Capability{"cpu"},
		Isolation:    backend.IsolationProcess,
		Regions:      []string{"us"},
		Capacity:     runner.Resources{Slots: 1, CPU: 8},
	}
	requirements := func(_ context.Context, task taskboard.Task) (*runner.Requirements, error) {
		switch task.Tenant {
		case "gpu":
			return &runner.Requirements{
				Capabilities: []delegate.Capability{"gpu"},
				MinIsolation: backend.IsolationContainer,
				Region:       "cn",
				Workspaces:   []artifact.WorkspaceRef{wsGpu},
				Commands:     []controlplane.CommandType{controlplane.ActionPause},
			}, nil
		case "cpu":
			return &runner.Requirements{
				Capabilities: []delegate.Capability{"cpu"},
				Region:       "us",
			}, nil
		default:
			return nil, nil
		}
	}

	var gpuApplied, cpuApplied atomic.Int64
	gpu, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-gpu",
		Model:             &prefixedCounterModel{prefix: "gpu", tool: "计数器", final: "gpu完成"},
		Tools:             []pipeline.Tool{countingTool("计数器", &gpuApplied)},
		Descriptor:        &gpuDesc,
		Requirements:      requirements,
		LeaseTTL:          2 * time.Second,
		PollInterval:      30 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 gpu 执行机: %v", err)
	}
	cpu, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-cpu",
		Model:             &prefixedCounterModel{prefix: "cpu", tool: "计数器", final: "cpu完成"},
		Tools:             []pipeline.Tool{countingTool("计数器", &cpuApplied)},
		Descriptor:        &cpuDesc,
		Requirements:      requirements,
		LeaseTTL:          2 * time.Second,
		PollInterval:      30 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cpu 执行机: %v", err)
	}
	if err := gpu.Start(ctx); err != nil {
		t.Fatalf("启动 gpu 执行机: %v", err)
	}
	if err := cpu.Start(ctx); err != nil {
		t.Fatalf("启动 cpu 执行机: %v", err)
	}
	t.Cleanup(func() {
		_ = gpu.CloseGraceful(context.WithoutCancel(ctx))
		_ = cpu.CloseGraceful(context.WithoutCancel(ctx))
	})

	control, err := cluster.New(ctx, cluster.Config{
		Model:        &prefixedCounterModel{prefix: "control", tool: "计数器", final: "unused"},
		WaitTimeout:  20 * time.Second,
		TaskIdentity: func(_ context.Context, _, user string) string { return user },
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面: %v", err)
	}
	t.Cleanup(func() { _ = control.Close() })

	res, err := control.Run(ctx, "sess-gpu", "gpu")
	if err != nil {
		t.Fatalf("投递 gpu 任务: %v", err)
	}
	if res.Status != "succeeded" || res.Final != "gpu完成" {
		t.Fatalf("gpu 任务结果不对（可能被不匹配的执行机领走）: %+v", res)
	}
	res, err = control.Run(ctx, "sess-cpu", "cpu")
	if err != nil {
		t.Fatalf("投递 cpu 任务: %v", err)
	}
	if res.Status != "succeeded" || res.Final != "cpu完成" {
		t.Fatalf("cpu 任务结果不对: %+v", res)
	}
	if gpuApplied.Load() != 1 || cpuApplied.Load() != 1 {
		t.Fatalf("工具施加次数不对: gpu=%d cpu=%d（want 1/1）", gpuApplied.Load(), cpuApplied.Load())
	}
}

// TestRemoteTakeoverReconciliationGate 失联接管前的宿主对账闸：闸未放行时
// 过期租约的任务不被接管；放行后才接管执行（fail-closed 接缝）。
func TestRemoteTakeoverReconciliationGate(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	control, err := cluster.New(ctx, cluster.Config{
		Model:       &prefixedCounterModel{prefix: "control", tool: "计数器", final: "unused"},
		WaitTimeout: 10 * time.Second,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面: %v", err)
	}
	t.Cleanup(func() { _ = control.Close() })

	const sessionID = "sess-takeover-gate"
	if err := control.Submit(ctx, sessionID, "跑"); err != nil {
		t.Fatalf("投递任务: %v", err)
	}
	// 模拟旧执行体认领后崩溃：短租约，等它过期。
	if _, err := control.Board().Claim(ctx, taskboard.TaskID(sessionID), "crashed-agent", taskboard.ClaimRequest{
		TTL: 100 * time.Millisecond,
	}); err != nil {
		t.Fatalf("模拟旧执行体认领: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	var allow atomic.Bool
	var applied atomic.Int64
	remote, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-gate",
		Model:             &prefixedCounterModel{prefix: "gate", tool: "计数器", final: "gate完成"},
		Tools:             []pipeline.Tool{countingTool("计数器", &applied)},
		LeaseTTL:          time.Second,
		PollInterval:      30 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
		ReconcileTakeover: func(context.Context, taskboard.Task) (bool, error) {
			return allow.Load(), nil
		},
	}, dsn)
	if err != nil {
		t.Fatalf("装配执行机: %v", err)
	}
	if err := remote.Start(ctx); err != nil {
		t.Fatalf("启动执行机: %v", err)
	}
	t.Cleanup(func() { _ = remote.CloseGraceful(context.WithoutCancel(ctx)) })

	// 闸不放行：过期租约不被接管，也没有结果事件。
	time.Sleep(250 * time.Millisecond)
	if n := resultEventCount(t, control, sessionID); n != 0 {
		t.Fatalf("对账闸未放行却产生 %d 条结果事件（被提前接管）", n)
	}
	tasks, err := control.Board().List(ctx)
	if err != nil {
		t.Fatalf("读任务板: %v", err)
	}
	for _, task := range tasks {
		if string(task.ID) == sessionID && task.Owner != "crashed-agent" {
			t.Fatalf("对账闸未放行却换了持有者: %+v", task)
		}
	}

	// 放行后接管执行。
	allow.Store(true)
	res, err := control.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待接管结果: %v", err)
	}
	if res.Status != "succeeded" || res.Final != "gate完成" {
		t.Fatalf("接管结果不对: %+v", res)
	}
	if applied.Load() != 1 {
		t.Fatalf("工具施加次数 = %d，want 1", applied.Load())
	}
}
