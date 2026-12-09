package workflow

// jointfault_test.go —— Workspace / Artifact / 控制面闸**联合故障矩阵**
// （runtime#175）。
//
// 三者的**各自**故障路径都有单点用例（artifact_test.go / workspace_test.go /
// control 包的 rerunfrom_test.go）；本文件钉的是**组合**：长任务的现实故障恰恰
// 是叠加的——Gate 挂起期间工作区竞争、产物记录缺失、控制指令陈旧三者交织时，
// 恢复路径的终态必须可解释：挂起保持、失败可见可重试、闸不误开、没有静默成功。
//
// 矩阵（每格真 PG + 内存对照）：
//
//   - 格 1：Gate 恢复 × workspace Reattach 竞争耗尽——决策不落库、挂起保持、
//     清障后可重试成功；
//   - 格 2：控制面 RerunFrom × 产物记录读失败——fail-closed，指令留痕不被
//     当成跳过判据的许可证，闸不误开；
//   - 格 3：Rerun × 控制指令陈旧——rejected_stale 留痕，产物失效判定不旁路
//     （失效集合仍被计算，能扩大重开集）；
//   - 格 4：三者同拍叠加——每个故障分别可见、快照不动、清障后一路走通、
//     无 goroutine 泄漏。
//
// 每格断言「终态 + 事件 + 可续跑」三件套，不止断言 error。

import (
	"context"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/controlplane"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"

	"github.com/yi-nology/goagent-runtime/control"
)

// flakyWorkspace 可注入竞争耗尽的 GateWorkspace 替身：前 failTimes 次
// Reattach 返回 ErrStale 形错误（workspace.Manager 的 CAS 竞争耗尽形态），
// 之后放行。Suspend 恒成功（挂起路径不受本故障影响）。
type flakyWorkspace struct {
	failTimes  atomic.Int32
	suspends   atomic.Int32
	reattaches atomic.Int32
}

func (w *flakyWorkspace) Suspend(ctx context.Context, runID, gateID string) error {
	w.suspends.Add(1)
	return nil
}

func (w *flakyWorkspace) Reattach(ctx context.Context, runID, gateID string) error {
	if w.failTimes.Add(-1) >= 0 {
		return errors.New("workspace: 快照序号竞争重试耗尽（ErrStale）")
	}
	w.reattaches.Add(1)
	return nil
}

// brokenBinder 可注入故障的 ArtifactBinder：recordsErr / refsErr 非 nil 时
// 对应读取报错；recordsMissing 时返回空记录（无产物记录 = fail-closed 进
// 重开集，而不是报错——kernel sop.Invalidate 缺省口径）。
type brokenBinder struct {
	recordsErr error
	refsErr    error
}

func (b *brokenBinder) Records(ctx context.Context, runID string) (map[string]sop.StepRecord, error) {
	if b.recordsErr != nil {
		return nil, b.recordsErr
	}
	return map[string]sop.StepRecord{}, nil
}

func (b *brokenBinder) CurrentRefs(ctx context.Context, runID string) (map[string]artifact.Ref, error) {
	if b.refsErr != nil {
		return nil, b.refsErr
	}
	return map[string]artifact.Ref{}, nil
}

// eventRecorder 事件留痕替身（断言「事件面可见」用）。
type eventRecorder struct {
	types []string
}

func (r *eventRecorder) publish(ctx context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error {
	r.types = append(r.types, typ)
	return nil
}

func (r *eventRecorder) has(typ string) bool {
	for _, t := range r.types {
		if t == typ {
			return true
		}
	}
	return false
}

func (r *eventRecorder) count(typ string) int {
	n := 0
	for _, t := range r.types {
		if t == typ {
			n++
		}
	}
	return n
}

// jointGateGraph prep → approve（人工闸）→ after：挂起恢复路径的最小图。
func jointGateGraph(t *testing.T, afterCalls *atomic.Int32) *Graph {
	t.Helper()
	g, err := NewGraph(
		ScriptNode("prep", func(context.Context, Input) (Values, error) {
			return Values{"x": String("1")}, nil
		}),
		GateNode("approve", Gate{Prompt: "请审批"}),
		ScriptNode("after", func(_ context.Context, _ Input) (Values, error) {
			if afterCalls != nil {
				afterCalls.Add(1)
			}
			return Values{"final": String("done")}, nil
		}, WithDependsOn("approve")),
	)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	return g
}

// jointStores 矩阵的两形态：内存对照 + 真 PG（无 DSN 时 PG 臂显式 skip）。
func jointStores(t *testing.T) []struct {
	name  string
	store func(t *testing.T) checkpoint.StoreCAS
} {
	return []struct {
		name  string
		store func(t *testing.T) checkpoint.StoreCAS
	}{
		{"memory", func(t *testing.T) checkpoint.StoreCAS { return newMemStore(t) }},
		{"pg", func(t *testing.T) checkpoint.StoreCAS { return pgSnapStore(t) }},
	}
}

// mustControl 装配控制面（单机文件参考实现；控制面的跨副本形态归宿主）。
func mustControl(t *testing.T) *control.Controller {
	t.Helper()
	store, err := control.OpenFile(joinTemp(t, "control.json"))
	if err != nil {
		t.Fatalf("打开控制存储失败: %v", err)
	}
	ctrl, err := control.New(store)
	if err != nil {
		t.Fatalf("装配控制器失败: %v", err)
	}
	return ctrl
}

// declareEpoch 声明支持面并返回当前运行视图代次（首次调用建状态，初始 1）。
func declareEpoch(t *testing.T, ctrl *control.Controller, runID string) uint64 {
	t.Helper()
	if err := ctrl.Declare(context.Background(), runID, controlplane.FullCommandSupport()); err != nil {
		t.Fatalf("Declare 失败: %v", err)
	}
	st, err := ctrl.State(context.Background(), runID)
	if err != nil {
		t.Fatalf("读控制状态失败: %v", err)
	}
	return st.Epoch
}

// submitRerun 提交一条 RerunFrom 指令并返回裁决（期望代次由调用方给——
// 格 3 用陈旧代次触发 rejected_stale）。
func submitRerun(t *testing.T, ctrl *control.Controller, runID string, expectedEpoch uint64, cmdID, stepID string) controlplane.Decision {
	t.Helper()
	dec, err := ctrl.Submit(context.Background(), control.Request{Command: controlplane.Command{
		ID:                 cmdID,
		Type:               controlplane.ActionRerunFrom,
		Target:             controlplane.CommandTarget{RunID: runID, StepID: stepID, AttemptID: 1},
		ExpectedGeneration: expectedEpoch,
		Operator:           "joint-fault-matrix",
		Basis:              "runtime#175",
	}}, control.SubmitOptions{AtSafePoint: true})
	if err != nil {
		t.Fatalf("提交 RerunFrom 失败: %v", err)
	}
	return dec
}

// TestJointGateWorkspaceExhausted 格 1：Gate 恢复 × workspace Reattach 竞争
// 耗尽。竞争耗尽期间决策不落库（挂起保持、令牌不变），清障后同一令牌重试
// 成功——恢复路径的失败可见且可重试，不静默、不悬死。
func TestJointGateWorkspaceExhausted(t *testing.T) {
	for _, form := range jointStores(t) {
		t.Run(form.name, func(t *testing.T) {
			store := form.store(t)
			ctx := context.Background()
			var afterCalls atomic.Int32
			events := &eventRecorder{}
			ws := &flakyWorkspace{}
			ws.failTimes.Store(2) // 前两次 Reattach 竞争耗尽
			eng2, err := New(Config{
				Store:         store,
				Emitter:       emitterFunc(events.publish),
				GateWorkspace: ws,
				Clock:         func() time.Time { return time.Now() },
			}, jointGateGraph(t, &afterCalls))
			if err != nil {
				t.Fatalf("装配执行器失败: %v", err)
			}

			res, err := eng2.Run(ctx, "joint-ws-1", nil)
			if err != nil || res.Status != contract.StatusWaitingApproval {
				t.Fatalf("挂起应是正常结果: res=%+v err=%v", res, err)
			}
			token := res.PendingToken
			if ws.suspends.Load() != 1 {
				t.Fatalf("挂起应调 Suspend 一次: %d", ws.suspends.Load())
			}

			// 竞争耗尽中的两次 Resume：决策不落库，错误可见可重试。
			for i := 0; i < 2; i++ {
				if _, err := eng2.Resume(ctx, "joint-ws-1", token, true, []byte("ok")); err == nil {
					t.Fatal("工作区竞争耗尽时决策必须被拒，不许静默落库")
				}
				// 挂起保持：再 Run 是幂等短路，令牌不变（闸没被动过）。
				again, rerr := eng2.Run(ctx, "joint-ws-1", nil)
				if rerr != nil || again.Status != contract.StatusWaitingApproval || again.PendingToken != token {
					t.Fatalf("失败决策不得改变挂起态: res=%+v err=%v", again, rerr)
				}
			}
			if events.has(EventRunFinished) {
				t.Fatal("决策未落库不应产生 run_finished 事件（静默成功）")
			}

			// 清障（竞争消停）：同一令牌重试成功，事件面可见终局。
			res3, err := eng2.Resume(ctx, "joint-ws-1", token, true, []byte("ok"))
			if err != nil || res3.Status != contract.StatusSucceeded {
				t.Fatalf("清障后重试应成功: res=%+v err=%v", res3, err)
			}
			if afterCalls.Load() != 1 {
				t.Fatalf("after 节点应恰好执行一次: %d", afterCalls.Load())
			}
			if !events.has(EventRunFinished) {
				t.Fatal("成功收口应产生 run_finished 事件（事件面可见）")
			}
			// 终态可读（三件套之「终态」）。
			st, serr := eng2.Status(ctx, "joint-ws-1")
			if serr != nil || st.Status != contract.StatusSucceeded {
				t.Fatalf("终态读取不对: %+v err=%v", st, serr)
			}
		})
	}
}

// TestJointRerunArtifactFailClosed 格 2：控制面 RerunFrom × 产物记录读失败。
// 指令被接受是「允许重跑」，不是「跳过判据」：binder 读取失败时 fail-closed
// 拒绝重跑，指令留痕原样保留（留痕 ≠ 执行），闸不误开；清障后按同一条指令
// 重跑成功。
func TestJointRerunArtifactFailClosed(t *testing.T) {
	for _, form := range jointStores(t) {
		t.Run(form.name, func(t *testing.T) {
			store := form.store(t)
			ctx := context.Background()
			var aCalls, cCalls atomic.Int32
			g, gerr := NewGraph(
				ScriptNode("a", func(context.Context, Input) (Values, error) {
					aCalls.Add(1)
					return Values{"v": String("1")}, nil
				}),
				ScriptNode("c", func(context.Context, Input) (Values, error) {
					cCalls.Add(1)
					return Values{"w": String("2")}, nil
				}, WithDependsOn("a")),
			)
			if gerr != nil {
				t.Fatalf("建图失败: %v", gerr)
			}
			eng, err := New(Config{Store: store, Artifacts: &brokenBinder{recordsErr: errors.New("simulated artifact store outage")}}, g)
			if err != nil {
				t.Fatalf("装配执行器失败: %v", err)
			}
			runID := "joint-art-1"
			if _, err := eng.Run(ctx, runID, nil); err != nil {
				t.Fatalf("首次 Run 失败: %v", err)
			}

			ctrl := mustControl(t)
			epoch := declareEpoch(t, ctrl, runID)
			dec := submitRerun(t, ctrl, runID, epoch, "rerun-art-1", "a")
			if !dec.Accepted() {
				t.Fatalf("RerunFrom 指令应被接受: %+v", dec)
			}

			// 宿主按指令重跑：binder 故障 ⇒ fail-closed（无法判定就重跑/
			// 拒绝猜测——这里走拒绝路径：读取失败不是「没有变化」）。
			if _, err := eng.Rerun(ctx, runID, "a"); err == nil {
				t.Fatal("产物记录读失败必须 fail-closed，不许静默重跑")
			}
			if aCalls.Load() != 1 || cCalls.Load() != 1 {
				t.Fatalf("fail-closed 期间不得执行任何节点: a=%d c=%d", aCalls.Load(), cCalls.Load())
			}
			// 指令留痕原样保留（接受态未被故障消费掉）。
			st2, serr2 := ctrl.State(ctx, runID)
			if serr2 != nil {
				t.Fatalf("重读控制状态失败: %v", serr2)
			}
			found := false
			for i := range st2.Commands {
				if st2.Commands[i].Command.ID == "rerun-art-1" && st2.Commands[i].Accepted {
					found = true
				}
			}
			if !found {
				t.Fatal("已接受的指令留痕不得被故障抹掉（留痕 ≠ 执行）")
			}

			// 清障：同一指令驱动下重跑成功（重开集 = a 及其下游）。
			eng3, err := New(Config{Store: store, Artifacts: &brokenBinder{}}, g)
			if err != nil {
				t.Fatalf("清障后装配执行器失败: %v", err)
			}
			if _, err := eng3.Rerun(ctx, runID, "a"); err != nil {
				t.Fatalf("清障后按原指令重跑应成功: %v", err)
			}
			if aCalls.Load() != 2 || cCalls.Load() != 2 {
				t.Fatalf("重开集应对齐 a 及下游: a=%d c=%d", aCalls.Load(), cCalls.Load())
			}
		})
	}
}

// TestJointRerunStaleInstruction 格 3：Rerun × 控制指令陈旧。期望代次过期
// 的指令得到 rejected_stale 并留痕；在先的赢家指令照常驱动重跑——且产物
// 失效判定**不旁路**：binder 报告的中游产物变化仍把节点并进重开集。
func TestJointRerunStaleInstruction(t *testing.T) {
	for _, form := range jointStores(t) {
		t.Run(form.name, func(t *testing.T) {
			store := form.store(t)
			ctx := context.Background()
			var aCalls, bCalls, cCalls atomic.Int32
			// a → b → c 线性图：指令从 b 重跑（指令集不含 a）；产物失效判定
			// 不得被指令旁路——判定仍独立计算并把失效节点并进重开集。
			g, gerr := NewGraph(
				ScriptNode("a", func(context.Context, Input) (Values, error) {
					aCalls.Add(1)
					return Values{"v": String("1")}, nil
				}),
				ScriptNode("b", func(context.Context, Input) (Values, error) {
					bCalls.Add(1)
					return Values{"v": String("2")}, nil
				}, WithDependsOn("a")),
				ScriptNode("c", func(context.Context, Input) (Values, error) {
					cCalls.Add(1)
					return Values{"w": String("3")}, nil
				}, WithDependsOn("b")),
			)
			if gerr != nil {
				t.Fatalf("建图失败: %v", gerr)
			}
			eng, err := New(Config{Store: store, Artifacts: &brokenBinder{}}, g)
			if err != nil {
				t.Fatalf("装配执行器失败: %v", err)
			}
			runID := "joint-stale-1"
			if _, err := eng.Run(ctx, runID, nil); err != nil {
				t.Fatalf("首次 Run 失败: %v", err)
			}

			ctrl := mustControl(t)
			epoch := declareEpoch(t, ctrl, runID)
			// 赢家：当前代次。
			dec1 := submitRerun(t, ctrl, runID, epoch, "rerun-ok", "b")
			if !dec1.Accepted() {
				t.Fatalf("当前代次指令应被接受: %+v", dec1)
			}
			// 输家：同一份期望代次再投（代次已被赢家推进）⇒ rejected_stale。
			dec2 := submitRerun(t, ctrl, runID, epoch, "rerun-late", "b")
			if dec2.Accepted() || dec2.Outcome != controlplane.DecisionRejectedStale {
				t.Fatalf("陈旧指令应 rejected_stale: %+v", dec2)
			}
			// 留痕：两条裁决都在控制状态里（一接受一拒绝），故障不抹历史。
			st2, serr2 := ctrl.State(ctx, runID)
			if serr2 != nil {
				t.Fatalf("重读控制状态失败: %v", serr2)
			}
			accepted, rejected := false, false
			for i := range st2.Commands {
				switch st2.Commands[i].Command.ID {
				case "rerun-ok":
					accepted = st2.Commands[i].Accepted
				case "rerun-late":
					rejected = !st2.Commands[i].Accepted
				}
			}
			if !accepted || !rejected {
				t.Fatalf("裁决留痕不全: accepted=%v rejected=%v", accepted, rejected)
			}

			// 赢家指令驱动重跑：失效判定**不旁路**——binder 无记录 ⇒
			// fail-closed（无法判定 = 不可信 ⇒ 进重开集）。可观察差异：
			// a 不在「从 b 重跑」的指令集里，却因失效判定被并进重开集；
			// 旁路判定的话 a 不会重跑（计数停在 1），这条断言即红。
			if _, err := eng.Rerun(ctx, runID, "b"); err != nil {
				t.Fatalf("按赢家指令重跑失败: %v", err)
			}
			if aCalls.Load() != 2 || bCalls.Load() != 2 || cCalls.Load() != 2 {
				t.Fatalf("失效判定应把无记录节点并进重开集: a=%d b=%d c=%d", aCalls.Load(), bCalls.Load(), cCalls.Load())
			}
		})
	}
}

// TestJointTripleFaultSameBeat 格 4：三者同拍叠加。工作区竞争、产物记录
// 故障、陈旧控制指令同时在场：每个故障**分别**可见、快照纹丝不动、没有
// 静默成功；全部清障后同一条路径一路走通；goroutine 不泄漏。
func TestJointTripleFaultSameBeat(t *testing.T) {
	for _, form := range jointStores(t) {
		t.Run(form.name, func(t *testing.T) {
			store := form.store(t)
			ctx := context.Background()
			var afterCalls atomic.Int32
			events := &eventRecorder{}
			ws := &flakyWorkspace{}
			ws.failTimes.Store(1) // Gate 恢复路径故障

			g := jointGateGraph(t, &afterCalls)
			eng, err := New(Config{
				Store:         store,
				Emitter:       emitterFunc(events.publish),
				GateWorkspace: ws,
				Artifacts:     &brokenBinder{refsErr: errors.New("simulated ref store outage")},
				Clock:         func() time.Time { return time.Now() },
			}, g)
			if err != nil {
				t.Fatalf("装配执行器失败: %v", err)
			}
			runID := "joint-triple-1"
			res, err := eng.Run(ctx, runID, nil)
			if err != nil || res.Status != contract.StatusWaitingApproval {
				t.Fatalf("挂起应是正常结果: res=%+v err=%v", res, err)
			}
			token := res.PendingToken

			ctrl := mustControl(t)
			epoch := declareEpoch(t, ctrl, runID)
			// 先投一条合法指令把代次推进（期望代次 0 在请求校验就被拒，
			// 不构成「视图过期」——陈旧必须发生在两条真实指令之间）。
			decWin := submitRerun(t, ctrl, runID, epoch, "triple-win", "prep")
			if !decWin.Accepted() {
				t.Fatalf("当前代次指令应被接受: %+v", decWin)
			}
			// 同拍故障一：陈旧指令（期望代次已被赢家推进 ⇒ 视图过期）。
			dec := submitRerun(t, ctrl, runID, epoch, "triple-late", "prep")
			if dec.Outcome != controlplane.DecisionRejectedStale {
				t.Fatalf("陈旧指令应 rejected_stale: %+v", dec)
			}
			// 同拍故障二：workspace 竞争耗尽 ⇒ 决策不落库。
			if _, rerr := eng.Resume(ctx, runID, token, true, []byte("ok")); rerr == nil {
				t.Fatal("工作区故障必须可见（决策拒绝），不许静默")
			}
			// 同拍故障三：产物引用读失败 ⇒ fail-closed（同拍试图 Rerun）。
			if _, aerr := eng.Rerun(ctx, runID, "prep"); aerr == nil {
				t.Fatal("产物判定故障必须 fail-closed，不许静默重跑")
			}

			// 三件套之「终态」：快照纹丝不动（挂起保持，令牌不变）。
			again, rerr := eng.Run(ctx, runID, nil)
			if rerr != nil || again.Status != contract.StatusWaitingApproval || again.PendingToken != token {
				t.Fatalf("叠加故障不得改变挂起态: res=%+v err=%v", again, rerr)
			}
			if events.has(EventRunFinished) {
				t.Fatal("叠加故障期间不得产生终局事件（静默成功）")
			}

			// goroutine 泄漏基线（故障注入的替身全是同步路径，不应留并发尾巴）。
			before := runtimeNumGoroutine()

			// 全部清障：workspace 放行、binder 恢复 → 同一令牌重试走通。
			ws.failTimes.Store(0)
			eng2, err := New(Config{
				Store:         store,
				Emitter:       emitterFunc(events.publish),
				GateWorkspace: ws,
				Artifacts:     &brokenBinder{},
				Clock:         func() time.Time { return time.Now() },
			}, g)
			if err != nil {
				t.Fatalf("清障后装配执行器失败: %v", err)
			}
			res2, err := eng2.Resume(ctx, runID, token, true, []byte("ok"))
			if err != nil || res2.Status != contract.StatusSucceeded {
				t.Fatalf("清障后应走通: res=%+v err=%v", res2, err)
			}
			if !events.has(EventRunFinished) {
				t.Fatal("成功收口应产生终局事件")
			}

			// 泄漏断言：留缓冲给运行时回收，超限即红。
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if runtimeNumGoroutine() <= before+2 {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
			t.Fatalf("goroutine 泄漏: before=%d after=%d", before, runtimeNumGoroutine())
		})
	}
}

// runtimeNumGoroutine 泄漏断言的采样点。
func runtimeNumGoroutine() int { return runtime.NumGoroutine() }

// joinTemp 临时目录内路径。
func joinTemp(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join(t.TempDir(), name)
}
