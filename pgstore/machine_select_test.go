package pgstore

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/controlplane"
	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/runner"
	"github.com/yi-nology/goagent-kernel/runner/runnertest"
)

// TestMachineDescriptorSelect 执行机类型化声明落库 + K-05 确定性选择：
// 能力/隔离/区域/工作区亲和四类条件都从同一份 runner.Descriptor 判。
func TestMachineDescriptorSelect(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	admin := basePool(t, dsn)
	schema, err := NewSchema(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = DropSchema(ctx, admin, schema) })
	if err := EnsureSchema(ctx, admin, schema); err != nil {
		t.Fatal(err)
	}
	pool := schemaPool(t, dsn, schema)
	ms := NewMachineStore(pool)

	now := time.Now()
	ms.UseClock(func() time.Time { return now })
	ttl := time.Minute
	wsGpu := artifact.WorkspaceRef{ID: "ws-gpu", Scope: "run", Owner: "owner"}
	wsCPU := artifact.WorkspaceRef{ID: "ws-cpu", Scope: "run", Owner: "owner"}
	gpu := runner.Descriptor{
		ID:           "gpu-1",
		Capabilities: []delegate.Capability{"gpu"},
		Isolation:    backend.IsolationContainer,
		Regions:      []string{"cn"},
		Workspaces:   []artifact.WorkspaceRef{wsGpu},
		Commands:     controlplane.CommandSupport{Pause: true},
		Capacity:     runner.Resources{CPU: 4, MemoryBytes: 1 << 30, Slots: 2},
	}
	cpu := runner.Descriptor{
		ID:           "cpu-1",
		Capabilities: []delegate.Capability{"cpu"},
		Isolation:    backend.IsolationProcess,
		Regions:      []string{"us"},
		Workspaces:   []artifact.WorkspaceRef{wsCPU},
		Capacity:     runner.Resources{CPU: 8, MemoryBytes: 2 << 30, Slots: 4},
	}
	if err := ms.Register(ctx, "gpu-1", MachineInfo{MaxConcurrent: 2, Descriptor: &gpu}, ttl); err != nil {
		t.Fatalf("注册 gpu: %v", err)
	}
	if err := ms.Register(ctx, "cpu-1", MachineInfo{MaxConcurrent: 4, Descriptor: &cpu}, ttl); err != nil {
		t.Fatalf("注册 cpu: %v", err)
	}

	got, err := ms.Get(ctx, "gpu-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Descriptor == nil || got.Descriptor.ID != "gpu-1" ||
		got.Descriptor.Isolation != backend.IsolationContainer ||
		len(got.Descriptor.Capabilities) != 1 {
		t.Fatalf("能力声明未往返: %+v", got.Descriptor)
	}

	req := runner.Requirements{
		Capabilities: []delegate.Capability{"gpu"},
		MinIsolation: backend.IsolationContainer,
		Region:       "cn",
		Workspaces:   []artifact.WorkspaceRef{wsGpu},
		Commands:     []controlplane.CommandType{controlplane.ActionPause},
	}
	chosen, err := ms.Select(ctx, req)
	if err != nil {
		t.Fatalf("Select(gpu): %v", err)
	}
	if chosen.ID != "gpu-1" {
		t.Fatalf("选中 %s，want gpu-1", chosen.ID)
	}

	// 缺能力。
	bad := req
	bad.Capabilities = []delegate.Capability{"tpu"}
	if _, err := ms.Select(ctx, bad); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("缺能力应 ErrNoCandidate: %v", err)
	}
	// 隔离不足。
	bad = req
	bad.MinIsolation = backend.IsolationVM
	if _, err := ms.Select(ctx, bad); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("隔离不足应 ErrNoCandidate: %v", err)
	}
	// 区域/工作区亲和冲突。
	bad = req
	bad.Region = "us"
	if _, err := ms.Select(ctx, bad); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("区域不符应 ErrNoCandidate: %v", err)
	}
	bad = req
	bad.Workspaces = []artifact.WorkspaceRef{{ID: "ws-other", Scope: "run", Owner: "owner"}}
	if _, err := ms.Select(ctx, bad); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("工作区不符应 ErrNoCandidate: %v", err)
	}

	// 能力声明 ID 必须与执行机身份一致。
	if err := ms.Register(ctx, "bad-1", MachineInfo{
		Descriptor: &runner.Descriptor{ID: "other"},
	}, ttl); err == nil {
		t.Fatal("能力声明 ID 不一致应拒")
	}

	// 离线机器不参与选择。
	now = now.Add(2 * time.Minute)
	if _, err := ms.Select(ctx, req); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("全部离线应 ErrNoCandidate: %v", err)
	}
}

// TestMachineSelectFair 加权公平只在可行集内比较 served/weight；平局按 ID
// 字典序；没有可行机器仍返回 runner.ErrNoCandidate。
func TestMachineSelectFair(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	admin := basePool(t, dsn)
	schema, err := NewSchema(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = DropSchema(ctx, admin, schema) })
	if err := EnsureSchema(ctx, admin, schema); err != nil {
		t.Fatal(err)
	}
	pool := schemaPool(t, dsn, schema)
	ms := NewMachineStore(pool)
	now := time.Now()
	ms.UseClock(func() time.Time { return now })

	desc := func(id string) runner.Descriptor {
		return runner.Descriptor{
			ID:           id,
			Capabilities: []delegate.Capability{"cpu"},
			Isolation:    backend.IsolationProcess,
			Regions:      []string{"us"},
			Capacity:     runner.Resources{CPU: 2, Slots: 1},
		}
	}
	a, b := desc("cpu-a"), desc("cpu-b")
	for _, d := range []runner.Descriptor{a, b} {
		if err := ms.Register(ctx, d.ID, MachineInfo{MaxConcurrent: 1, Descriptor: &d}, time.Minute); err != nil {
			t.Fatalf("注册 %s: %v", d.ID, err)
		}
	}
	req := runner.Requirements{
		Capabilities: []delegate.Capability{"cpu"},
		Region:       "us",
	}
	pick, err := ms.SelectFair(ctx, req, FairSelection{
		Served: map[string]uint64{"cpu-a": 2, "cpu-b": 0},
	})
	if err != nil {
		t.Fatalf("SelectFair: %v", err)
	}
	if pick.Machine.ID != "cpu-b" {
		t.Fatalf("欠账最小的机器应是 cpu-b，实得 %s", pick.Machine.ID)
	}
	pick.Picker.Record(pick.Machine.ID)
	// served: a=2, b=1 → 仍 b（1 < 2）。
	pick, err = ms.SelectFair(ctx, req, FairSelection{Served: pick.Picker.Served()})
	if err != nil || pick.Machine.ID != "cpu-b" {
		t.Fatalf("第二次公平选择不对: %+v err=%v", pick, err)
	}
	pick.Picker.Record(pick.Machine.ID)
	// served: a=2, b=2 → 平局按 ID 字典序（cpu-a）。
	pick, err = ms.SelectFair(ctx, req, FairSelection{Served: pick.Picker.Served()})
	if err != nil || pick.Machine.ID != "cpu-a" {
		t.Fatalf("平局应按 ID 字典序: %+v err=%v", pick, err)
	}

	bad := req
	bad.Capabilities = []delegate.Capability{"tpu"}
	if _, err := ms.SelectFair(ctx, bad, FairSelection{}); !errors.Is(err, runner.ErrNoCandidate) {
		t.Fatalf("无可行机器应 ErrNoCandidate: %v", err)
	}
}

// TestMachineStoreRunnerContract 接入 kernel v0.86.0 共享执行体选择器契约套件
// （runner/runnertest）：四类拒绝原因 / 亲和命中 / 空候选 / 确定性选择，判据归 kernel。
func TestMachineStoreRunnerContract(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	admin := basePool(t, dsn)

	runnertest.Run(t, func(t *testing.T) runnertest.Harness {
		schema, err := NewSchema(ctx, admin)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = DropSchema(ctx, admin, schema) })
		if err := EnsureSchema(ctx, admin, schema); err != nil {
			t.Fatal(err)
		}
		pool := schemaPool(t, dsn, schema)
		ms := NewMachineStore(pool)
		now := time.Now()
		ms.UseClock(func() time.Time { return now })

		return runnertest.Harness{
			Install: func(t *testing.T, descs []runner.Descriptor) {
				t.Helper()
				existing, err := ms.List(ctx)
				if err != nil {
					t.Fatalf("清空前 List 失败: %v", err)
				}
				for _, mc := range existing {
					if err := ms.Deregister(ctx, mc.ID); err != nil {
						t.Fatalf("注销旧执行机 %s 失败: %v", mc.ID, err)
					}
				}
				for i := range descs {
					d := descs[i]
					if err := ms.Register(ctx, d.ID, MachineInfo{
						MaxConcurrent: d.Capacity.Slots,
						Descriptor:    &d,
					}, time.Minute); err != nil {
						t.Fatalf("注册执行机 %s 失败: %v", d.ID, err)
					}
				}
			},
			Select: func(ctx context.Context, req runner.Requirements) (runner.Descriptor, error) {
				mc, err := ms.Select(ctx, req)
				if err != nil {
					return runner.Descriptor{}, err
				}
				if mc.Descriptor == nil {
					return runner.Descriptor{}, errors.New("pgstore: 选中的执行机缺少 Descriptor")
				}
				return *mc.Descriptor, nil
			},
		}
	})
}
