package control_test

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/yi-nology/goagent-kernel/controlplane"

	"github.com/yi-nology/goagent-runtime/control"
	"github.com/yi-nology/goagent-runtime/storage"
	"github.com/yi-nology/goagent-runtime/workflow"
)

// TestRerunFromControlToWorkflow 钉住 #578 的最后一项装配：
//
//	control 接受 RerunFrom → 控制状态持久化（进程重启）→ 宿主按
//	State.Commands 消费 → workflow.Rerun 从指定步骤重跑。
//
// control 包刻意不驱动流程执行（ADR-0017 边界）；本用例展示宿主如何把
// 「已接受的指令」接到 workflow 的显式重跑面，不是框架替宿主做决定。
func TestRerunFromControlToWorkflow(t *testing.T) {
	ctx := context.Background()
	var a, b, c atomic.Int32
	node := func(id string, counter *atomic.Int32, opts ...workflow.NodeOption) workflow.Node {
		return workflow.ScriptNode(id, func(context.Context, workflow.Input) (workflow.Values, error) {
			counter.Add(1)
			return workflow.Values{"v": workflow.Int(1)}, nil
		}, opts...)
	}
	g, err := workflow.NewGraph(
		node("a", &a),
		node("b", &b, workflow.WithInputs(map[string]workflow.Binding{"v": workflow.Bind("a", "v")})),
		node("c", &c, workflow.WithInputs(map[string]workflow.Binding{"v": workflow.Bind("b", "v")})),
	)
	if err != nil {
		t.Fatalf("建图失败：%v", err)
	}
	eng, err := workflow.New(workflow.Config{Store: storage.NewMem().Checkpoints()}, g)
	if err != nil {
		t.Fatalf("装配执行器失败：%v", err)
	}
	runID := "run-rerunfrom"
	if _, err := eng.Run(ctx, runID, nil); err != nil {
		t.Fatalf("首次 Run 失败：%v", err)
	}
	if a.Load() != 1 || b.Load() != 1 || c.Load() != 1 {
		t.Fatalf("首次执行次数不对：a=%d b=%d c=%d", a.Load(), b.Load(), c.Load())
	}

	// 控制面：声明支持面 → 提交 RerunFrom → 指令被接受并落盘。
	path := filepath.Join(t.TempDir(), "control.json")
	store, err := control.OpenFile(path)
	if err != nil {
		t.Fatalf("打开控制存储失败：%v", err)
	}
	ctrl, err := control.New(store)
	if err != nil {
		t.Fatalf("装配控制器失败：%v", err)
	}
	if err := ctrl.Declare(ctx, runID, controlplane.FullCommandSupport()); err != nil {
		t.Fatalf("Declare 失败：%v", err)
	}
	st, err := ctrl.State(ctx, runID)
	if err != nil {
		t.Fatalf("读控制状态失败：%v", err)
	}
	cmd := controlplane.Command{
		ID:                 "rerun-from-a",
		Type:               controlplane.ActionRerunFrom,
		Target:             controlplane.CommandTarget{RunID: runID, StepID: "a", AttemptID: 1},
		ExpectedGeneration: st.Epoch,
		Operator:           "test",
		Basis:              "host assembly e2e",
	}
	dec, err := ctrl.Submit(ctx, control.Request{Command: cmd}, control.SubmitOptions{AtSafePoint: true})
	if err != nil {
		t.Fatalf("提交 RerunFrom 失败：%v", err)
	}
	if !dec.Accepted() {
		t.Fatalf("RerunFrom 应被接受：%+v", dec)
	}

	// 模拟进程重启：重新打开同一存储，已接受指令仍在。
	store2, err := control.OpenFile(path)
	if err != nil {
		t.Fatalf("重启后打开控制存储失败：%v", err)
	}
	ctrl2, err := control.New(store2)
	if err != nil {
		t.Fatalf("重启后装配控制器失败：%v", err)
	}
	st2, err := ctrl2.State(ctx, runID)
	if err != nil {
		t.Fatalf("重启后读控制状态失败：%v", err)
	}
	var accepted *controlplane.Command
	for i := range st2.Commands {
		rec := st2.Commands[i]
		if rec.Command.ID == cmd.ID && rec.Accepted {
			accepted = &rec.Command
			break
		}
	}
	if accepted == nil {
		t.Fatalf("重启后未找到已接受的 RerunFrom：%+v", st2.Commands)
	}

	// 宿主消费：把 RerunFrom 的目标步骤交给 workflow 显式重跑。
	if _, err := eng.Rerun(ctx, accepted.Target.RunID, string(accepted.Target.StepID)); err != nil {
		t.Fatalf("按已接受指令重跑失败：%v", err)
	}
	if a.Load() != 2 || b.Load() != 2 || c.Load() != 2 {
		t.Fatalf("RerunFrom 应从 a 起重跑整条下游：a=%d b=%d c=%d", a.Load(), b.Load(), c.Load())
	}
}
