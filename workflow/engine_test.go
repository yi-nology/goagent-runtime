package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"

	"github.com/yi-nology/goagent-runtime/storage"
)

func newMemStore(t *testing.T) checkpoint.StoreCAS {
	t.Helper()
	return storage.NewMem().Checkpoints()
}

func mustEngine(t *testing.T, store checkpoint.StoreCAS, g *Graph) *Engine {
	t.Helper()
	eng, err := New(Config{Store: store}, g)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	return eng
}

func stepStatus(t *testing.T, res *Result, id string) Step {
	t.Helper()
	for _, s := range res.Steps {
		if s.ID == id {
			return s
		}
	}
	t.Fatalf("结果里没有节点 %s: %+v", id, res.Steps)
	return Step{}
}

func TestRunSequentialVariablesAndCachedResult(t *testing.T) {
	store := newMemStore(t)
	var extractCalls, checkCalls, summaryCalls atomic.Int32
	g := mustGraph(t,
		ScriptNode("extract", func(_ context.Context, in Input) (Values, error) {
			extractCalls.Add(1)
			return Values{"qty": Int(42)}, nil
		}),
		ScriptNode("check", func(_ context.Context, in Input) (Values, error) {
			checkCalls.Add(1)
			n, err := in.Values["qty"].AsInt()
			if err != nil {
				return nil, err
			}
			return Values{"ok": Bool(n > 0), "qty": Int(n)}, nil
		}, WithInputs(map[string]Binding{"qty": BindTyped("extract", "qty", TypeNumber)})),
		ScriptNode("summary", func(_ context.Context, in Input) (Values, error) {
			summaryCalls.Add(1)
			n, _ := in.Values["qty"].AsInt()
			return Values{"final": String(fmt.Sprintf("qty=%d", n))}, nil
		}, WithInputs(map[string]Binding{"qty": Bind("check", "qty")})),
	)
	eng := mustEngine(t, store, g)
	ctx := context.Background()

	res, err := eng.Run(ctx, "seq-1", Values{"seed": String("x")})
	if err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("状态不是 succeeded: %s", res.Status)
	}
	final, ok := res.Output("summary", "final")
	if !ok {
		t.Fatalf("缺少 summary.final: %+v", res.Outputs)
	}
	if s, _ := final.AsString(); s != "qty=42" {
		t.Fatalf("变量传递结果不对: %s", s)
	}
	st, err := eng.Status(ctx, "seq-1")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Exists || st.Status != contract.StatusSucceeded || len(st.Done) != 3 {
		t.Fatalf("快照投影不对: %+v", st)
	}
	// 首次提交 seq1 + 三个波次各一次 + 终态一次 = seq5。
	if st.Seq != 5 {
		t.Fatalf("快照序号不符合预期: got %d want 5", st.Seq)
	}

	// 已终结且无未完节点：再 Run 是读缓存，不再执行任何节点。
	res2, err := eng.Run(ctx, "seq-1", nil)
	if err != nil {
		t.Fatalf("重复 Run 失败: %v", err)
	}
	if res2.Status != contract.StatusSucceeded {
		t.Fatalf("重复 Run 状态不对: %s", res2.Status)
	}
	if extractCalls.Load() != 1 || checkCalls.Load() != 1 || summaryCalls.Load() != 1 {
		t.Fatalf("重复 Run 重放了节点: extract=%d check=%d summary=%d",
			extractCalls.Load(), checkCalls.Load(), summaryCalls.Load())
	}

	plan, err := eng.Plan(ctx, "seq-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Run) != 0 || len(plan.Skip) != 3 || plan.Blocked {
		t.Fatalf("完成后的计划应为全跳过: %+v", plan)
	}
}

func TestRunParallelWaveConcurrently(t *testing.T) {
	store := newMemStore(t)
	entered := make(chan string, 2)
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	node := func(id string) RunFunc {
		return func(ctx context.Context, _ Input) (Values, error) {
			select {
			case entered <- id:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case <-release:
				return Values{"v": String(id)}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	g := mustGraph(t,
		ScriptNode("a", node("a")),
		ScriptNode("b", node("b")),
		ScriptNode("join", func(_ context.Context, in Input) (Values, error) {
			av, _ := in.Values["a"].AsString()
			bv, _ := in.Values["b"].AsString()
			return Values{"both": String(av + "+" + bv)}, nil
		}, WithInputs(map[string]Binding{
			"a": Bind("a", "v"), "b": Bind("b", "v"),
		})),
	)
	eng := mustEngine(t, store, g)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	type outcome struct {
		res *Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := eng.Run(ctx, "parallel-1", nil)
		done <- outcome{res: res, err: err}
	}()
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case id := <-entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatalf("并行波次没有同时进入两个节点（串行了？）: %v", ctx.Err())
		}
	}
	if !seen["a"] || !seen["b"] {
		t.Fatalf("并行节点进入不完整: %v", seen)
	}
	close(release)
	released = true
	out := <-done
	if out.err != nil {
		t.Fatalf("Run 失败: %v", out.err)
	}
	both, ok := out.res.Output("join", "both")
	if !ok {
		t.Fatalf("并行汇聚缺输出: %+v", out.res.Outputs)
	}
	s, _ := both.AsString()
	if s != "a+b" && s != "b+a" {
		t.Fatalf("并行汇聚值不对: %s", s)
	}
}

func TestConditionalBranchAndSkipPropagation(t *testing.T) {
	store := newMemStore(t)
	var branchARuns, onlyRuns atomic.Int32
	g := mustGraph(t,
		ScriptNode("root", func(context.Context, Input) (Values, error) {
			return Values{"x": String("r")}, nil
		}),
		ScriptNode("branch_a", func(context.Context, Input) (Values, error) {
			branchARuns.Add(1)
			return Values{"a": String("A")}, nil
		}, WithInputs(map[string]Binding{"x": Bind("root", "x")}),
			WithWhen(func(context.Context, Input) (bool, error) { return false, nil })),
		ScriptNode("branch_b", func(context.Context, Input) (Values, error) {
			return Values{"b": String("B")}, nil
		}, WithInputs(map[string]Binding{"x": Bind("root", "x")}),
			WithWhen(func(context.Context, Input) (bool, error) { return true, nil })),
		ScriptNode("join", func(_ context.Context, in Input) (Values, error) {
			_, hasA := in.Values["a"]
			b, _ := in.Values["b"].AsString()
			return Values{"has_a": Bool(hasA), "b": String(b)}, nil
		}, WithInputs(map[string]Binding{
			"a": BindOptional("branch_a", "a"),
			"b": Bind("branch_b", "b"),
		})),
		ScriptNode("only_a", func(context.Context, Input) (Values, error) {
			onlyRuns.Add(1)
			return Values{}, nil
		}, WithDependsOn("branch_a")),
	)
	eng := mustEngine(t, store, g)
	res, err := eng.Run(context.Background(), "cond-1", nil)
	if err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("状态不是 succeeded: %s", res.Status)
	}
	if branchARuns.Load() != 0 {
		t.Fatalf("条件为 false 的节点执行体被调用了")
	}
	if onlyRuns.Load() != 0 {
		t.Fatalf("上游全跳过时下游没有自动跳过")
	}
	if got := stepStatus(t, res, "branch_a").Status; got != contract.StatusSkipped {
		t.Fatalf("branch_a 应为 skipped: %s", got)
	}
	if got := stepStatus(t, res, "only_a").Status; got != contract.StatusSkipped {
		t.Fatalf("only_a 应自动 skipped: %s", got)
	}
	join := stepStatus(t, res, "join")
	if join.Status != contract.StatusSucceeded {
		t.Fatalf("混依赖汇聚应执行: %s", join.Status)
	}
	if hasA, _ := join.Output["has_a"].AsBool(); hasA {
		t.Fatalf("可选绑定在跳过上游时不应有值")
	}
}

func TestRequiredBindingFromSkippedBranchFailsNode(t *testing.T) {
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) {
			return Values{"v": String("A")}, nil
		}, WithWhen(func(context.Context, Input) (bool, error) { return false, nil })),
		ScriptNode("b", func(context.Context, Input) (Values, error) {
			return Values{"v": String("B")}, nil
		}),
		ScriptNode("join", func(context.Context, Input) (Values, error) {
			return Values{}, nil
		}, WithInputs(map[string]Binding{
			"a": Bind("a", "v"), // 必需：上游跳过 ⇒ 输入缺失 ⇒ 节点失败
			"b": Bind("b", "v"),
		})),
	)
	eng := mustEngine(t, newMemStore(t), g)
	res, err := eng.Run(context.Background(), "cond-req", nil)
	if err == nil || !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("期望 ErrNodeFailed，实际 %v", err)
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("状态不是 failed: %s", res.Status)
	}
	if got := stepStatus(t, res, "join").Status; got != contract.StatusFailed {
		t.Fatalf("join 应 failed: %s", got)
	}
}

func TestRetryAndFailurePolicies(t *testing.T) {
	t.Run("重试后成功", func(t *testing.T) {
		var calls atomic.Int32
		g := mustGraph(t,
			ScriptNode("flaky", func(context.Context, Input) (Values, error) {
				if calls.Add(1) < 3 {
					return nil, errors.New("暂态失败")
				}
				return Values{"ok": Bool(true)}, nil
			}, WithMaxAttempts(3)),
		)
		eng := mustEngine(t, newMemStore(t), g)
		res, err := eng.Run(context.Background(), "retry-1", nil)
		if err != nil {
			t.Fatalf("Run 失败: %v", err)
		}
		if calls.Load() != 3 {
			t.Fatalf("尝试次数不对: %d", calls.Load())
		}
		if stepStatus(t, res, "flaky").Attempt != 3 {
			t.Fatalf("结果里的尝试号不是 3")
		}
	})

	t.Run("abort 失败 → 终态且可显式重跑", func(t *testing.T) {
		var fail atomic.Bool
		fail.Store(true)
		var calls atomic.Int32
		g := mustGraph(t,
			ScriptNode("work", func(context.Context, Input) (Values, error) {
				calls.Add(1)
				if fail.Load() {
					return nil, errors.New("硬失败")
				}
				return Values{"ok": Bool(true)}, nil
			}),
			ScriptNode("after", func(context.Context, Input) (Values, error) {
				return Values{"ok": Bool(true)}, nil
			}, WithDependsOn("work")),
		)
		store := newMemStore(t)
		eng := mustEngine(t, store, g)
		res, err := eng.Run(context.Background(), "abort-1", nil)
		if err == nil || !errors.Is(err, ErrNodeFailed) {
			t.Fatalf("期望 ErrNodeFailed，实际 %v", err)
		}
		if res.Status != contract.StatusFailed {
			t.Fatalf("状态不是 failed: %s", res.Status)
		}
		if !errors.Is(err, err) || res.Steps[0].Error == "" {
			t.Fatalf("失败原因没有进结果: %+v", res.Steps)
		}
		// 终态不自动重开：直接 Run 命 kernel 的「终结 + 仍有未完成步骤」阻断。
		if _, err := eng.Run(context.Background(), "abort-1", nil); !errors.Is(err, ErrBlocked) {
			t.Fatalf("已终结的运行直接 Run 应报 ErrBlocked: %v", err)
		}
		// 宿主显式重跑才继续。
		fail.Store(false)
		res, err = eng.Rerun(context.Background(), "abort-1")
		if err != nil {
			t.Fatalf("Rerun 失败: %v", err)
		}
		if res.Status != contract.StatusSucceeded {
			t.Fatalf("重跑后状态不是 succeeded: %s", res.Status)
		}
		if calls.Load() != 2 {
			t.Fatalf("重跑应重试失败节点一次: %d", calls.Load())
		}
	})

	t.Run("skip 失败 → 下游全跳过且运行成功", func(t *testing.T) {
		g := mustGraph(t,
			ScriptNode("bad", func(context.Context, Input) (Values, error) {
				return nil, errors.New("可跳过失败")
			}, WithErrorPolicy(PolicySkip)),
			ScriptNode("after", func(context.Context, Input) (Values, error) {
				return Values{}, nil
			}, WithDependsOn("bad")),
		)
		eng := mustEngine(t, newMemStore(t), g)
		res, err := eng.Run(context.Background(), "skip-1", nil)
		if err != nil {
			t.Fatalf("skip 策略下 Run 不应报错: %v", err)
		}
		if res.Status != contract.StatusSucceeded {
			t.Fatalf("状态不是 succeeded: %s", res.Status)
		}
		if got := stepStatus(t, res, "bad").Status; got != contract.StatusSkipped {
			t.Fatalf("bad 应为 skipped: %s", got)
		}
		if stepStatus(t, res, "bad").Error == "" {
			t.Fatalf("skip 也要保留失败原因")
		}
		if got := stepStatus(t, res, "after").Status; got != contract.StatusSkipped {
			t.Fatalf("after 应自动 skipped: %s", got)
		}
	})
}

func TestHumanGateSuspendAndResume(t *testing.T) {
	store := newMemStore(t)
	var decisions atomic.Int32
	g := mustGraph(t,
		ScriptNode("prep", func(context.Context, Input) (Values, error) {
			return Values{"x": String("prepared")}, nil
		}),
		GateNode("approve", Gate{
			Prompt: "请审批该订单",
			OnDecision: func(_ context.Context, in Input, approved bool, decision []byte) (Values, error) {
				decisions.Add(1)
				if !approved {
					return nil, errors.New("人工拒绝")
				}
				x, _ := in.Values["x"].AsString()
				return Values{"decided": String(string(decision)), "x": String(x)}, nil
			},
		}, WithInputs(map[string]Binding{"x": Bind("prep", "x")})),
		ScriptNode("after", func(_ context.Context, in Input) (Values, error) {
			d, _ := in.Values["decided"].AsString()
			return Values{"final": String("after-" + d)}, nil
		}, WithInputs(map[string]Binding{"decided": Bind("approve", "decided")})),
	)
	eng := mustEngine(t, store, g)
	ctx := context.Background()

	res, err := eng.Run(ctx, "gate-1", nil)
	if err != nil {
		t.Fatalf("挂起不应是错误: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("状态不是 waiting_approval: %s", res.Status)
	}
	if res.PendingNode != "approve" || res.PendingToken == "" {
		t.Fatalf("挂起锚点缺失: %+v", res)
	}
	if res.PendingPrompt != "请审批该订单" {
		t.Fatalf("挂起说明缺失: %q", res.PendingPrompt)
	}
	// Run 再次调用是挂起幂等短路，不执行任何节点。
	again, err := eng.Run(ctx, "gate-1", nil)
	if err != nil || again.Status != contract.StatusWaitingApproval || again.PendingToken != res.PendingToken {
		t.Fatalf("挂起态 Run 短路不对: res=%+v err=%v", again, err)
	}

	if _, err := eng.Resume(ctx, "gate-1", "wrong-token", true, nil); !errors.Is(err, ErrStaleDecision) {
		t.Fatalf("陈旧令牌应被拒: %v", err)
	}
	res, err = eng.Resume(ctx, "gate-1", res.PendingToken, true, []byte("ok"))
	if err != nil {
		t.Fatalf("Resume 失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("决策后状态不是 succeeded: %s", res.Status)
	}
	after := stepStatus(t, res, "after")
	if after.Status != contract.StatusSucceeded {
		t.Fatalf("决策后下游没有执行: %+v", after)
	}
	if got, _ := after.Output["final"].AsString(); got != "after-ok" {
		t.Fatalf("决策载荷没有传到下游: %q", got)
	}
	if decisions.Load() != 1 {
		t.Fatalf("决策映射被调次数不对: %d", decisions.Load())
	}
	// 决策已消费：重复 Resume 必须拒绝。
	if _, err := eng.Resume(ctx, "gate-1", res.PendingToken, true, nil); !errors.Is(err, ErrNotAwaiting) {
		t.Fatalf("重复决策应报 ErrNotAwaiting: %v", err)
	}
}

func TestHumanGateRejectionAndNewTokenOnRerun(t *testing.T) {
	g := mustGraph(t,
		GateNode("approve", Gate{
			OnDecision: func(_ context.Context, _ Input, approved bool, _ []byte) (Values, error) {
				if !approved {
					return nil, errors.New("拒绝")
				}
				return Values{}, nil
			},
		}),
	)
	eng := mustEngine(t, newMemStore(t), g)
	ctx := context.Background()
	res, err := eng.Run(ctx, "gate-reject", nil)
	if err != nil {
		t.Fatalf("挂起不应是错误: %v", err)
	}
	oldToken := res.PendingToken
	res, err = eng.Resume(ctx, "gate-reject", oldToken, false, nil)
	if err == nil || !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("拒绝后应按 abort 报 ErrNodeFailed: %v", err)
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("状态不是 failed: %s", res.Status)
	}
	// 显式重跑 → 再次挂起，令牌必须换新（旧决策不能放行新挂起）。
	res, err = eng.Rerun(ctx, "gate-reject")
	if err != nil {
		t.Fatalf("Rerun 失败: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("重跑后应再次挂起: %s", res.Status)
	}
	if res.PendingToken == oldToken {
		t.Fatalf("重跑后令牌没有变化（陈旧决策可能误放行）")
	}
	if _, err := eng.Resume(ctx, "gate-reject", oldToken, true, nil); !errors.Is(err, ErrStaleDecision) {
		t.Fatalf("旧令牌必须被拒: %v", err)
	}
}

func TestSubWorkflowAndNestedGates(t *testing.T) {
	sub := mustGraph(t,
		ScriptNode("s1", func(context.Context, Input) (Values, error) {
			return Values{"v": String("sub-v")}, nil
		}),
		GateNode("g1", Gate{Prompt: "子流程第一道闸"}, WithDependsOn("s1")),
		GateNode("g2", Gate{Prompt: "子流程第二道闸"}, WithDependsOn("g1")),
		ScriptNode("s2", func(_ context.Context, in Input) (Values, error) {
			v, _ := in.Values["v"].AsString()
			return Values{"final": String("sub:" + v)}, nil
		}, WithDependsOn("g2"), WithInputs(map[string]Binding{"v": Bind("s1", "v")})),
	)
	parent := mustGraph(t,
		ScriptNode("p1", func(context.Context, Input) (Values, error) {
			return Values{"start": String("p")}, nil
		}),
		SubNode("sub", sub, WithDependsOn("p1"), WithInputs(map[string]Binding{
			"start": Bind("p1", "start"),
		}), WithSubOutput(func(res *Result) Values {
			v, _ := res.Output("s2", "final")
			return Values{"final": v}
		})),
		ScriptNode("p2", func(_ context.Context, in Input) (Values, error) {
			v, _ := in.Values["final"].AsString()
			return Values{"final": String("parent:" + v)}, nil
		}, WithInputs(map[string]Binding{"final": Bind("sub", "final")})),
	)
	eng := mustEngine(t, newMemStore(t), parent)
	ctx := context.Background()

	res, err := eng.Run(ctx, "sub-1", nil)
	if err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval || res.PendingNode != "sub" {
		t.Fatalf("子流程内挂起没有冒泡到父级: %+v", res)
	}
	token1 := res.PendingToken

	res, err = eng.Resume(ctx, "sub-1", token1, true, nil)
	if err != nil {
		t.Fatalf("第一次决策失败: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval || res.PendingNode != "sub" {
		t.Fatalf("第二道闸没有再次冒泡: %+v", res)
	}
	token2 := res.PendingToken
	if token2 == token1 {
		t.Fatalf("第二道闸的令牌不应与第一道相同: %q", token2)
	}
	if _, err := eng.Resume(ctx, "sub-1", token1, true, nil); !errors.Is(err, ErrStaleDecision) {
		t.Fatalf("第一道闸的旧令牌必须被拒: %v", err)
	}
	res, err = eng.Resume(ctx, "sub-1", token2, true, nil)
	if err != nil {
		t.Fatalf("第二次决策失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("父流程没有收口: %s", res.Status)
	}
	final, ok := res.Output("p2", "final")
	if !ok {
		t.Fatalf("父流程末节点缺少输出: %+v", res.Outputs)
	}
	if got, _ := final.AsString(); got != "parent:sub:sub-v" {
		t.Fatalf("子流程输出没有传回父级: %q", got)
	}
}

func TestRestartRecoveryResumesFromSnapshot(t *testing.T) {
	store := newMemStore(t)
	var aCalls, bCalls, cCalls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	var bOnce atomic.Bool
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) {
			aCalls.Add(1)
			return Values{"v": String("a")}, nil
		}),
		ScriptNode("b", func(c context.Context, _ Input) (Values, error) {
			bCalls.Add(1)
			if bOnce.CompareAndSwap(false, true) {
				cancel() // 模拟进程在 b 执行中被打断
				return nil, errors.New("被中断")
			}
			return Values{"v": String("b")}, nil
		}, WithDependsOn("a")),
		ScriptNode("c", func(context.Context, Input) (Values, error) {
			cCalls.Add(1)
			return Values{"v": String("c")}, nil
		}, WithDependsOn("b")),
	)
	eng := mustEngine(t, store, g)
	res, err := eng.Run(ctx, "restart-1", nil)
	if err == nil {
		t.Fatalf("被打断的运行应报错")
	}
	if res.Status != contract.StatusInterrupted {
		t.Fatalf("结果状态应为 interrupted: %s", res.Status)
	}
	st, err := eng.Status(context.Background(), "restart-1")
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != contract.StatusRunning {
		t.Fatalf("中断不应落终态（快照必须可续跑）: %s", st.Status)
	}
	if len(st.Done) != 1 || st.Done[0] != "a" {
		t.Fatalf("中断点已完成集不对: %v", st.Done)
	}

	// 模拟进程重启：同一存储，新执行器。
	eng2 := mustEngine(t, store, g)
	res, err = eng2.Run(context.Background(), "restart-1", nil)
	if err != nil {
		t.Fatalf("重启后续跑失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("续跑状态不是 succeeded: %s", res.Status)
	}
	if aCalls.Load() != 1 {
		t.Fatalf("已完成节点被重跑: a=%d", aCalls.Load())
	}
	if bCalls.Load() != 2 || cCalls.Load() != 1 {
		t.Fatalf("未完成节点续跑次数不对: b=%d c=%d", bCalls.Load(), cCalls.Load())
	}
}

func TestRerunCascadeRecomputesDescendants(t *testing.T) {
	var aCalls, bCalls, cCalls atomic.Int32
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) {
			aCalls.Add(1)
			return Values{"v": String("a")}, nil
		}),
		ScriptNode("b", func(_ context.Context, in Input) (Values, error) {
			bCalls.Add(1)
			v, _ := in.Values["a"].AsString()
			return Values{"v": String(v + "b")}, nil
		}, WithDependsOn("a"), WithInputs(map[string]Binding{"a": Bind("a", "v")})),
		ScriptNode("c", func(_ context.Context, in Input) (Values, error) {
			cCalls.Add(1)
			v, _ := in.Values["b"].AsString()
			return Values{"v": String(v + "c")}, nil
		}, WithDependsOn("b"), WithInputs(map[string]Binding{"b": Bind("b", "v")})),
	)
	eng := mustEngine(t, newMemStore(t), g)
	ctx := context.Background()
	res, err := eng.Run(ctx, "rerun-1", nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("首跑失败: res=%+v err=%v", res, err)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 1 || cCalls.Load() != 1 {
		t.Fatalf("首跑次数不对")
	}

	// 只重跑 b：a 保持完成，b 及其下游 c 级联重跑。
	res, err = eng.Rerun(ctx, "rerun-1", "b")
	if err != nil {
		t.Fatalf("重跑 b 失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("重跑后状态不是 succeeded: %s", res.Status)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 2 || cCalls.Load() != 2 {
		t.Fatalf("依赖级联不对: a=%d b=%d c=%d", aCalls.Load(), bCalls.Load(), cCalls.Load())
	}

	// 重跑 a：三级全部级联。
	if _, err = eng.Rerun(ctx, "rerun-1", "a"); err != nil {
		t.Fatalf("重跑 a 失败: %v", err)
	}
	if aCalls.Load() != 2 || bCalls.Load() != 3 || cCalls.Load() != 3 {
		t.Fatalf("全链路级联不对: a=%d b=%d c=%d", aCalls.Load(), bCalls.Load(), cCalls.Load())
	}

	// 未知节点不能静默忽略。
	if err := eng.Reopen(ctx, "rerun-1", "nope"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("未知节点应报 ErrUnknownNode: %v", err)
	}
}

func TestGraphGrowthIsVersionMismatch(t *testing.T) {
	store := newMemStore(t)
	g1 := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("b", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("a")),
	)
	eng1 := mustEngine(t, store, g1)
	if _, err := eng1.Run(context.Background(), "grow-1", nil); err != nil {
		t.Fatalf("首跑失败: %v", err)
	}
	// 图增长 = 新版本；新版执行器不得作用到在跑实例（K-01 版本绑定）。
	g2 := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("b", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("a")),
		ScriptNode("c", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("b")),
	)
	eng2 := mustEngine(t, store, g2)
	if _, err := eng2.Run(context.Background(), "grow-1", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("图增长应以新版本被拒（sop.ErrVersionMismatch）: %v", err)
	}
	// 同一份新图新开 Run 正常执行。
	res, err := eng2.Run(context.Background(), "grow-2", nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("新版本新 Run 失败: res=%+v err=%v", res, err)
	}
}

func TestInputMismatchOnResume(t *testing.T) {
	g := mustGraph(t, ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }))
	eng := mustEngine(t, newMemStore(t), g)
	ctx := context.Background()
	if _, err := eng.Run(ctx, "input-1", Values{"x": String("one")}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Run(ctx, "input-1", Values{"x": String("two")}); !errors.Is(err, ErrInputMismatch) {
		t.Fatalf("换输入续跑应被拒: %v", err)
	}
	// 同一份输入可以重复提供。
	if _, err := eng.Run(ctx, "input-1", Values{"x": String("one")}); err != nil {
		t.Fatalf("同输入续跑失败: %v", err)
	}
}

func TestStaleReplicaResultRejected(t *testing.T) {
	store := newMemStore(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	g := mustGraph(t,
		ScriptNode("slow", func(ctx context.Context, _ Input) (Values, error) {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return Values{"v": String("ok")}, nil
		}),
		ScriptNode("after", func(context.Context, Input) (Values, error) {
			return Values{"v": String("done")}, nil
		}, WithDependsOn("slow")),
	)
	engA := mustEngine(t, store, g)
	engB := mustEngine(t, store, g)
	input := Values{"seed": String("same")}

	errA := make(chan error, 1)
	go func() {
		_, err := engA.Run(context.Background(), "race-1", input)
		errA <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatalf("副本 A 没有进入执行体")
	}

	// 副本 B 从同一快照起跑并先收口（模拟接管者先完成）。
	resB, errB := engB.Run(context.Background(), "race-1", input)
	if errB != nil {
		t.Fatalf("副本 B 执行失败: %v", errB)
	}
	if resB.Status != contract.StatusSucceeded {
		t.Fatalf("副本 B 状态不对: %s", resB.Status)
	}

	close(release)
	err := <-errA
	if err == nil {
		t.Fatalf("陈旧副本的结果必须被拒，实际成功了")
	}
	if !errors.Is(err, checkpoint.ErrStaleSeq) {
		t.Fatalf("陈旧结果应命 kernel 的 ErrStaleSeq: %v", err)
	}
}

func TestEventsAndPayloadIdentity(t *testing.T) {
	type rec struct {
		typ     string
		payload map[string]any
	}
	var events []rec
	emitter := emitterFunc(func(_ context.Context, sessionID, _ string, _ *uint64, typ, _ string, payload map[string]any) error {
		events = append(events, rec{typ: typ, payload: payload})
		if sessionID != "evt-1" {
			t.Errorf("事件 sessionID 应等于 runID: %s", sessionID)
		}
		return nil
	})
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("b", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("a")),
	)
	eng, err := New(Config{Store: newMemStore(t), Emitter: emitter}, g)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Run(context.Background(), "evt-1", nil); err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, ev := range events {
		kinds = append(kinds, ev.typ)
		if got, ok := ev.payload["run_id"]; !ok || got != "evt-1" {
			t.Fatalf("事件缺少 run_id: %+v", ev)
		}
	}
	want := []string{
		EventRunStarted,
		EventStepStarted, EventStepFinished,
		EventStepStarted, EventStepFinished,
		EventRunFinished,
	}
	if len(kinds) != len(want) {
		t.Fatalf("事件序列长度不对:\n got %v\nwant %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("事件序列不对:\n got %v\nwant %v", kinds, want)
		}
	}
}

type emitterFunc func(ctx context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error

func (f emitterFunc) Publish(ctx context.Context, sessionID, caseID string, stepID *uint64, typ, level string, payload map[string]any) error {
	return f(ctx, sessionID, caseID, stepID, typ, level, payload)
}

func TestSnapshotFieldsKeepHostKeys(t *testing.T) {
	store := newMemStore(t)
	ctx := context.Background()
	g := mustGraph(t, ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }))
	if err := store.SaveIfNewer(ctx, checkpoint.Snapshot{
		RunID: "host-1", Seq: 1, Status: "created",
		Fields: map[string]string{"tenant": "t-9", "trace_hint": "abc"},
	}); err != nil {
		t.Fatal(err)
	}
	eng := mustEngine(t, store, g)
	if _, err := eng.Run(ctx, "host-1", nil); err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load(ctx, "host-1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Fields["tenant"] != "t-9" || snap.Fields["trace_hint"] != "abc" {
		t.Fatalf("宿主开放字段被覆盖: %+v", snap.Fields)
	}
	// 快照的引擎字段是合法 JSON。
	for k, v := range snap.Fields {
		if len(k) > len("output.") && k[:len("output.")] == "output." {
			var out Values
			if err := json.Unmarshal([]byte(v), &out); err != nil {
				t.Fatalf("输出字段不是合法值集合: %s=%s", k, v)
			}
		}
	}
}
func TestRunAsyncWait(t *testing.T) {
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) {
			return Values{"v": String("async")}, nil
		}),
	)
	eng := mustEngine(t, newMemStore(t), g)
	fut := eng.RunAsync(context.Background(), "async-1", nil)
	res, err := fut.Wait(context.Background())
	if err != nil {
		t.Fatalf("异步运行失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("异步运行状态不对: %s", res.Status)
	}
	if v, ok := res.Output("a", "v"); !ok {
		t.Fatalf("异步运行输出缺失: %+v", res.Outputs)
	} else if s, _ := v.AsString(); s != "async" {
		t.Fatalf("异步运行输出漂移: %q", s)
	}
	if !fut.IsDone() {
		t.Fatalf("Wait 返回后 IsDone 应为 true")
	}
}

func TestUnknownStatusNotAutoFinalized(t *testing.T) {
	store := newMemStore(t)
	ctx := context.Background()
	if err := store.SaveIfNewer(ctx, checkpoint.Snapshot{
		RunID: "unknown-1", Seq: 1, Status: "host_aborted", Done: []string{"a"},
	}); err != nil {
		t.Fatal(err)
	}
	g := mustGraph(t, ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }))
	eng := mustEngine(t, store, g)
	res, err := eng.Run(ctx, "unknown-1", nil)
	if err == nil || !errors.Is(err, ErrBlocked) {
		t.Fatalf("词表外状态不得自动收口: res=%+v err=%v", res, err)
	}
	snap, lerr := store.Load(ctx, "unknown-1")
	if lerr != nil {
		t.Fatal(lerr)
	}
	if snap.Status != "host_aborted" {
		t.Fatalf("词表外状态被篡改: %s", snap.Status)
	}
}

type failingEmitter struct{ calls atomic.Int32 }

func (f *failingEmitter) Publish(context.Context, string, string, *uint64, string, string, map[string]any) error {
	f.calls.Add(1)
	return errors.New("事件总线不可用")
}

func TestEmitFailureVisible(t *testing.T) {
	em := &failingEmitter{}
	var notified atomic.Int32
	g := mustGraph(t, ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }))
	eng, err := New(Config{
		Store:       newMemStore(t),
		Emitter:     em,
		OnEmitError: func(error) { notified.Add(1) },
	}, g)
	if err != nil {
		t.Fatal(err)
	}
	res, err := eng.Run(context.Background(), "emit-1", nil)
	if err != nil {
		t.Fatalf("事件失败不应改变业务结果: %v", err)
	}
	if res.EmitFailed == 0 {
		t.Fatalf("事件发射失败没有被计数")
	}
	if int(res.EmitFailed) != int(em.calls.Load()) {
		t.Fatalf("计数与发射尝试不一致: %d vs %d", res.EmitFailed, em.calls.Load())
	}
	if notified.Load() == 0 {
		t.Fatalf("OnEmitError 没有被调用")
	}
}

func TestNodePanicIsAttributedAndRerunnable(t *testing.T) {
	var boom atomic.Bool
	boom.Store(true)
	g := mustGraph(t,
		ScriptNode("work", func(context.Context, Input) (Values, error) {
			if boom.Load() {
				panic("boom")
			}
			return Values{"ok": Bool(true)}, nil
		}),
	)
	eng := mustEngine(t, newMemStore(t), g)
	res, err := eng.Run(context.Background(), "panic-1", nil)
	if err == nil || !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("panic 应收编为节点失败: %v", err)
	}
	step := stepStatus(t, res, "work")
	if step.Status != contract.StatusFailed || !strings.Contains(step.Error, "boom") {
		t.Fatalf("panic 没有归因到节点: %+v", step)
	}
	boom.Store(false)
	res, err = eng.Rerun(context.Background(), "panic-1", "work")
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("panic 后显式重跑失败: res=%+v err=%v", res, err)
	}
}

func TestGateExpiryMaterializesExpired(t *testing.T) {
	store := newMemStore(t)
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	g := mustGraph(t,
		GateNode("approve", Gate{
			Prompt:  "限时审批",
			Timeout: time.Minute,
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{}, nil
			},
		}),
	)
	eng, err := New(Config{Store: store, Clock: clock}, g)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "gate-expire", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("首次挂起失败: res=%+v err=%v", res, err)
	}
	token := res.PendingToken
	st, err := eng.Status(ctx, "gate-expire")
	if err != nil {
		t.Fatal(err)
	}
	if st.Expired {
		t.Fatalf("时限未到不应报 Expired")
	}
	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()
	st, err = eng.Status(ctx, "gate-expire")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Expired {
		t.Fatalf("时限已过 Status 应报 Expired")
	}
	res, err = eng.Resume(ctx, "gate-expire", token, true, nil)
	if !errors.Is(err, ErrGateExpired) {
		t.Fatalf("超时决策应报 ErrGateExpired: %v", err)
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("超时后运行应落 failed: %s", res.Status)
	}
	if got := stepStatus(t, res, "approve").Status; got != contract.StatusExpired {
		t.Fatalf("节点状态应为 expired: %s", got)
	}
	st, err = eng.Status(ctx, "gate-expire")
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != contract.StatusFailed || st.Expired {
		t.Fatalf("超时物化后状态不对: %+v", st)
	}
	// 已终结且节点未完成：直接 Run 必须被 kernel 阻断，显式 Rerun 才继续。
	if _, err := eng.Run(ctx, "gate-expire", nil); !errors.Is(err, ErrBlocked) {
		t.Fatalf("超时后直接 Run 应报 ErrBlocked: %v", err)
	}
}

func TestGateApprovalBindsInputVersion(t *testing.T) {
	store := newMemStore(t)
	g := mustGraph(t,
		ScriptNode("prep", func(context.Context, Input) (Values, error) {
			return Values{"x": String("original")}, nil
		}),
		GateNode("approve", Gate{
			OnDecision: func(_ context.Context, in Input, approved bool, _ []byte) (Values, error) {
				if !approved {
					return nil, errors.New("拒绝")
				}
				x, _ := in.Values["x"].AsString()
				return Values{"approved_value": String(x)}, nil
			},
		}, WithInputs(map[string]Binding{"x": BindTyped("prep", "x", TypeString)})),
	)
	eng := mustEngine(t, store, g)
	ctx := context.Background()
	res, err := eng.Run(ctx, "gate-digest", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("挂起失败: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	// 模拟挂起期间输入被改（外部篡改/未来上游重跑）：改快照里的上游输出。
	snap, err := store.Load(ctx, "gate-digest")
	if err != nil {
		t.Fatal(err)
	}
	tampered, err := json.Marshal(Values{"x": String("changed")})
	if err != nil {
		t.Fatal(err)
	}
	snap.Fields["output.prep"] = string(tampered)
	snap.Seq++
	if err := store.SaveIfNewer(ctx, snap); err != nil {
		t.Fatalf("改写快照失败: %v", err)
	}

	res, err = eng.Resume(ctx, "gate-digest", token, true, nil)
	if !errors.Is(err, ErrGateInputChanged) {
		t.Fatalf("输入变化后批准应被拒: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("拒绝恢复后应保持挂起: %s", res.Status)
	}
	// 拒绝不受输入绑定限制（不把旧输入当成已批准的事实）。
	if _, err := eng.Resume(ctx, "gate-digest", token, false, nil); !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("显式拒绝应可落库并按 abort 收口: %v", err)
	}
}

func TestGateReturnToRerunsTarget(t *testing.T) {
	store := newMemStore(t)
	var prepCalls atomic.Int32
	g := mustGraph(t,
		ScriptNode("prep", func(context.Context, Input) (Values, error) {
			prepCalls.Add(1)
			return Values{"x": String("v")}, nil
		}),
		GateNode("approve", Gate{Prompt: "审批方案"},
			WithDependsOn("prep"),
			WithInputs(map[string]Binding{"x": Bind("prep", "x")})),
		ScriptNode("after", func(context.Context, Input) (Values, error) {
			return Values{"ok": Bool(true)}, nil
		}, WithDependsOn("approve")),
	)
	eng := mustEngine(t, store, g)
	ctx := context.Background()
	res, err := eng.Run(ctx, "gate-return", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("挂起失败: res=%+v err=%v", res, err)
	}
	token1 := res.PendingToken

	res, err = eng.ReturnTo(ctx, "gate-return", token1, "prep", []byte("方案要重写"))
	if err != nil {
		t.Fatalf("ReturnTo 失败: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("退回后应再次挂起（gate 在退回路径上）: %s", res.Status)
	}
	if prepCalls.Load() != 2 {
		t.Fatalf("退回目标节点应重跑: prep=%d", prepCalls.Load())
	}
	if res.PendingToken == token1 {
		t.Fatalf("退回后令牌必须换新")
	}
	if _, err := eng.Resume(ctx, "gate-return", token1, true, nil); !errors.Is(err, ErrStaleDecision) {
		t.Fatalf("旧令牌必须被拒: %v", err)
	}
	snap, err := store.Load(ctx, "gate-return")
	if err != nil {
		t.Fatal(err)
	}
	if got := snap.Fields["gate_return_to.approve"]; got != "prep" {
		t.Fatalf("退回目标没有留痕: %q", got)
	}
	res, err = eng.Resume(ctx, "gate-return", res.PendingToken, true, nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("二次审批失败: res=%+v err=%v", res, err)
	}
	if prepCalls.Load() != 2 {
		t.Fatalf("二次审批不应重跑 preps: %d", prepCalls.Load())
	}
}

func TestConcurrentGateResumeSingleWinner(t *testing.T) {
	store := newMemStore(t)
	var decisions atomic.Int32
	g := mustGraph(t,
		GateNode("approve", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				decisions.Add(1)
				return Values{"ok": Bool(true)}, nil
			},
		}),
	)
	engA := mustEngine(t, store, g)
	engB := mustEngine(t, store, g)
	ctx := context.Background()
	res, err := engA.Run(ctx, "gate-race", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("挂起失败: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	type outcome struct {
		res *Result
		err error
	}
	out := make(chan outcome, 2)
	for _, eng := range []*Engine{engA, engB} {
		eng := eng
		go func() {
			r, e := eng.Resume(ctx, "gate-race", token, true, nil)
			out <- outcome{res: r, err: e}
		}()
	}
	var okCount, errCount int
	for i := 0; i < 2; i++ {
		got := <-out
		if got.err == nil {
			okCount++
			if got.res.Status != contract.StatusSucceeded {
				t.Fatalf("赢家状态不是 succeeded: %s", got.res.Status)
			}
		} else {
			errCount++
			if !errors.Is(got.err, checkpoint.ErrStaleSeq) && !errors.Is(got.err, ErrNotAwaiting) {
				t.Fatalf("输家错误应可判（陈旧/非挂起）: %v", got.err)
			}
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("并发决策必须单赢家: ok=%d err=%d", okCount, errCount)
	}
	if decisions.Load() < 1 {
		t.Fatalf("决策映射没有被调用")
	}
	snap, err := store.Load(ctx, "gate-race")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != contract.StatusSucceeded {
		t.Fatalf("最终状态不是 succeeded: %s", snap.Status)
	}
}

func TestSubWorkflowGateReturnTo(t *testing.T) {
	sub := mustGraph(t,
		ScriptNode("s1", func(context.Context, Input) (Values, error) {
			return Values{"v": String("sub")}, nil
		}),
		GateNode("gate", Gate{Prompt: "子流程审批"}, WithDependsOn("s1")),
	)
	parent := mustGraph(t,
		SubNode("sub", sub, WithSubOutput(func(res *Result) Values {
			return Values{"done": Bool(res.Status == contract.StatusSucceeded)}
		})),
	)
	eng := mustEngine(t, newMemStore(t), parent)
	ctx := context.Background()
	res, err := eng.Run(ctx, "sub-return", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("子流程挂起失败: res=%+v err=%v", res, err)
	}
	oldToken := res.PendingToken
	res, err = eng.ReturnTo(ctx, "sub-return", oldToken, "s1", nil)
	if err != nil {
		t.Fatalf("子流程退回失败: %v", err)
	}
	if res.Status != contract.StatusWaitingApproval || res.PendingNode != "sub" {
		t.Fatalf("退回后子流程应再次挂起: %+v", res)
	}
	if res.PendingToken == oldToken {
		t.Fatalf("子流程退回后令牌必须换新")
	}
	res, err = eng.Resume(ctx, "sub-return", res.PendingToken, true, nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("子流程二次审批失败: res=%+v err=%v", res, err)
	}
}

func TestSubWorkflowGateExpiryPropagates(t *testing.T) {
	now := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	sub := mustGraph(t,
		GateNode("gate", Gate{Prompt: "子流程限时审批", Timeout: time.Minute}),
	)
	parent := mustGraph(t, SubNode("sub", sub))
	eng, err := New(Config{Store: newMemStore(t), Clock: clock}, parent)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "sub-expire", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("子流程挂起失败: res=%+v err=%v", res, err)
	}
	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()
	st, err := eng.Status(ctx, "sub-expire")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Expired {
		t.Fatalf("子流程超时后父级 Status 应报 Expired")
	}
	res, err = eng.Run(ctx, "sub-expire", nil)
	if !errors.Is(err, ErrGateExpired) {
		t.Fatalf("子流程超时后父 Run 应报 ErrGateExpired: %v", err)
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("父运行应落 failed: %s", res.Status)
	}
}

func TestGatePendingDigestUsesKernelArtifact(t *testing.T) {
	store := newMemStore(t)
	g := mustGraph(t, GateNode("approve", Gate{Prompt: "审批"}))
	eng := mustEngine(t, store, g)
	ctx := context.Background()
	if _, err := eng.Run(ctx, "gate-artifact-digest", nil); err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load(ctx, "gate-artifact-digest")
	if err != nil {
		t.Fatal(err)
	}
	raw := snap.Fields["pending_digest"]
	d, err := artifact.ParseDigest(raw)
	if err != nil {
		t.Fatalf("挂起摘要不是 kernel artifact 形态: %q / %v", raw, err)
	}
	if !d.Valid() {
		t.Fatalf("挂起摘要不合法: %+v", d)
	}
}

func TestEngineVersionBinding(t *testing.T) {
	store := newMemStore(t)
	g1 := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("b", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("a")),
	)
	eng1 := mustEngine(t, store, g1)
	ref := eng1.VersionRef()
	if ref.Definition == "" || ref.Version == "" || ref.Digest == "" {
		t.Fatalf("版本引用不完整: %+v", ref)
	}
	ctx := context.Background()
	if _, err := eng1.Run(ctx, "ver-1", nil); err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load(ctx, "ver-1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Fields["definition_id"] != string(ref.Definition) ||
		snap.Fields["version_id"] != string(ref.Version) ||
		snap.Fields["version_digest"] != ref.Digest {
		t.Fatalf("快照没有绑定版本身份: %+v", snap.Fields)
	}
	// 同图新执行器可续跑（读缓存）。
	eng2 := mustEngine(t, store, g1)
	if _, err := eng2.Run(ctx, "ver-1", nil); err != nil {
		t.Fatalf("同版本续跑失败: %v", err)
	}
	// 不同图（自动派生版本不同）⇒ 版本不匹配，不得作用到在跑实例。
	g2 := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("c", func(context.Context, Input) (Values, error) { return Values{}, nil }, WithDependsOn("a")),
	)
	eng3 := mustEngine(t, store, g2)
	if _, err := eng3.Run(ctx, "ver-1", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("换图续跑应报 sop.ErrVersionMismatch: %v", err)
	}
}

func TestExplicitVersionContentMismatch(t *testing.T) {
	store := newMemStore(t)
	eng1, err := New(Config{Store: store, VersionID: "v1"}, mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
	))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng1.Run(context.Background(), "ver-explicit", nil); err != nil {
		t.Fatal(err)
	}
	eng2, err := New(Config{Store: store, VersionID: "v1"}, mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }),
		ScriptNode("b", func(context.Context, Input) (Values, error) { return Values{}, nil }),
	))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng2.Run(context.Background(), "ver-explicit", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("同名版本内容变化应报 sop.ErrVersionMismatch: %v", err)
	}
}

func TestLegacySnapshotBindsVersion(t *testing.T) {
	store := newMemStore(t)
	ctx := context.Background()
	if err := store.SaveIfNewer(ctx, checkpoint.Snapshot{
		RunID: "legacy-ver", Seq: 1, Status: contract.StatusRunning,
	}); err != nil {
		t.Fatal(err)
	}
	g := mustGraph(t, ScriptNode("a", func(context.Context, Input) (Values, error) { return Values{}, nil }))
	eng := mustEngine(t, store, g)
	if _, err := eng.Run(ctx, "legacy-ver", nil); err != nil {
		t.Fatalf("旧快照应补绑版本后执行: %v", err)
	}
	snap, err := store.Load(ctx, "legacy-ver")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Fields["definition_id"] == "" || snap.Fields["version_id"] == "" {
		t.Fatalf("旧快照没有补绑版本: %+v", snap.Fields)
	}
}

// TestEventIdentityPrecedence 步骤级 executor 优先于引擎级身份；步骤未声明
// 时回落到引擎身份（Trace 的 StepTrace 需要两者都正确）。
func TestEventIdentityPrecedence(t *testing.T) {
	var (
		mu     sync.Mutex
		events []struct {
			typ     string
			payload map[string]any
		}
	)
	emitter := emitterFunc(func(_ context.Context, _ string, _ string, _ *uint64, typ string, _ string, payload map[string]any) error {
		mu.Lock()
		events = append(events, struct {
			typ     string
			payload map[string]any
		}{typ: typ, payload: payload})
		mu.Unlock()
		return nil
	})
	g := mustGraph(t,
		ScriptNode("explicit", func(context.Context, Input) (Values, error) { return Values{}, nil },
			WithExecutor("node-exec")),
		ScriptNode("implicit", func(context.Context, Input) (Values, error) { return Values{}, nil }),
	)
	eng, err := New(Config{
		Store: newMemStore(t), Emitter: emitter,
		Executor: "engine-exec", Machine: "engine-machine",
	}, g)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Run(context.Background(), "evt-identity", nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	events = append([]struct {
		typ     string
		payload map[string]any
	}(nil), events...)
	mu.Unlock()
	for _, ev := range events {
		if ev.typ == EventStepStarted || ev.typ == EventStepFinished {
			node, _ := ev.payload["node_id"].(string)
			wantExecutor := "node-exec"
			if node == "implicit" {
				wantExecutor = "engine-exec"
			}
			if got := ev.payload["executor"]; got != wantExecutor {
				t.Fatalf("%s %s 的 executor = %v，want %s", ev.typ, node, got, wantExecutor)
			}
			if got := ev.payload["machine"]; got != "engine-machine" {
				t.Fatalf("%s %s 的 machine = %v，want engine-machine", ev.typ, node, got)
			}
		}
		if ev.typ == EventRunStarted {
			if got := ev.payload["executor"]; got != "engine-exec" {
				t.Fatalf("run_started executor = %v，want engine-exec", got)
			}
		}
	}
}
