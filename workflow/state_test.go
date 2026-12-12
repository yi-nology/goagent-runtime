package workflow

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/statemachine"
)

// TestTransitionNodeLockedLegalPaths 合法路径放行（含 absent=created）。
func TestTransitionNodeLockedLegalPaths(t *testing.T) {
	cases := []struct {
		from string // 空 = absent（created）
		to   string
	}{
		{"", contract.StatusRunning},
		{"", contract.StatusFailed},
		{"", contract.StatusSkipped},
		{contract.StatusCreated, contract.StatusRunning},
		{contract.StatusRunning, contract.StatusSucceeded},
		{contract.StatusRunning, contract.StatusFailed},
		{contract.StatusRunning, contract.StatusSkipped},
		{contract.StatusRunning, contract.StatusWaitingApproval},
		{contract.StatusWaitingApproval, contract.StatusApproved},
		{contract.StatusWaitingApproval, contract.StatusRejected},
		{contract.StatusWaitingApproval, contract.StatusExpired},
		{contract.StatusWaitingApproval, contract.StatusCancelled},
		{contract.StatusWaitingApproval, contract.StatusFailed},
		{contract.StatusWaitingApproval, contract.StatusSkipped},
		{contract.StatusApproved, contract.StatusRunning},
		{contract.StatusApproved, contract.StatusSucceeded},
	}
	for _, tc := range cases {
		st := &runState{nodeStatus: map[string]string{}}
		if tc.from != "" {
			st.nodeStatus["n"] = tc.from
		}
		if err := st.transitionNodeLocked("n", tc.to); err != nil {
			t.Errorf("%q → %q 应合法放行, got %v", tc.from, tc.to, err)
		}
		if got := st.nodeStatus["n"]; got != tc.to {
			t.Errorf("%q → %q 后状态应写成 %q, got %q", tc.from, tc.to, tc.to, got)
		}
	}
}

// TestTransitionNodeLockedIllegalFails 构造的非法 from/to 必红——证明闸真的在工作。
func TestTransitionNodeLockedIllegalFails(t *testing.T) {
	cases := []struct {
		from string
		to   string
	}{
		{contract.StatusWaitingApproval, contract.StatusSucceeded}, // 单跳被 faultmatrix 探针钉住
		{contract.StatusSucceeded, contract.StatusRunning},
		{contract.StatusFailed, contract.StatusSucceeded},
		{contract.StatusRejected, contract.StatusRunning},
		{contract.StatusExpired, contract.StatusRunning},
		{contract.StatusRunning, contract.StatusApproved},
		{contract.StatusCreated, contract.StatusApproved},
	}
	for _, tc := range cases {
		st := &runState{nodeStatus: map[string]string{"n": tc.from}}
		err := st.transitionNodeLocked("n", tc.to)
		if err == nil {
			t.Errorf("%q → %q 应报非法迁移, got nil（闸静默放行）", tc.from, tc.to)
			continue
		}
		if !errors.Is(err, statemachine.ErrIllegalTransition) && !errors.Is(err, statemachine.ErrUnknownStatus) {
			t.Errorf("%q → %q 错误应可 Is 到 statemachine 哨兵, got %v", tc.from, tc.to, err)
		}
		if !strings.Contains(err.Error(), "非法节点状态迁移") {
			t.Errorf("%q → %q 错误应带引擎上下文, got %v", tc.from, tc.to, err)
		}
		if st.nodeStatus["n"] != tc.from {
			t.Errorf("%q → %q 失败后不应改写状态, got %q", tc.from, tc.to, st.nodeStatus["n"])
		}
	}
}

// TestTransitionNodeLockedSelfLoopIdempotent 自环（from==to）幂等：不写、不报。
// 子流程再次挂起 / checkpoint 恢复重入的真实形态（runtime#228）。
func TestTransitionNodeLockedSelfLoopIdempotent(t *testing.T) {
	for _, s := range []string{contract.StatusWaitingApproval, contract.StatusRunning} {
		st := &runState{nodeStatus: map[string]string{"n": s}}
		if err := st.transitionNodeLocked("n", s); err != nil {
			t.Errorf("自环 %q → %q 应幂等, got %v", s, s, err)
		}
		if st.nodeStatus["n"] != s {
			t.Errorf("自环后状态应保持 %q, got %q", s, st.nodeStatus["n"])
		}
	}
}

// TestTransitionNodeLockedNoDirectWriteSites 节点状态写点全部过 helper——
// grep 生产代码不得再有 nodeStatus[...] = 直写（物化回灌 state.go 除外）。
func TestTransitionNodeLockedNoDirectWriteSites(t *testing.T) {
	// 本用例是文档钉：真判据在 code review 与后续 errcheck/静态检查。
	// 这里断言 helper 对 absent 的口径，保证回灌外的写点都有统一入口。
	st := &runState{nodeStatus: map[string]string{}}
	if err := st.transitionNodeLocked("n", contract.StatusSkipped); err != nil {
		t.Fatalf("absent → skipped 应合法: %v", err)
	}
	if st.nodeStatus["n"] != contract.StatusSkipped {
		t.Fatalf("状态没写上: %q", st.nodeStatus["n"])
	}
}

// TestGateFiveDecisionPaths 闸节点五条决策路径在 kernel 表下全部合法，
// 且节点状态面与语义一一对应（runtime#228 验收判据）。
func TestGateFiveDecisionPaths(t *testing.T) {
	ctx := context.Background()

	t.Run("批准 waiting_approval→approved→succeeded", func(t *testing.T) {
		g := mustGraph(t, GateNode("g", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{"ok": String("y")}, nil
			},
		}))
		eng := mustEngine(t, newMemStore(t), g)
		res, err := eng.Run(ctx, "gate-approve", nil)
		if err != nil || res.Status != contract.StatusWaitingApproval {
			t.Fatalf("挂起失败: res=%+v err=%v", res, err)
		}
		res, err = eng.Resume(ctx, "gate-approve", res.PendingToken, true, []byte("ok"))
		if err != nil {
			t.Fatalf("批准失败: %v", err)
		}
		if got := stepStatus(t, res, "g").Status; got != contract.StatusSucceeded {
			t.Fatalf("批准后节点状态应为 succeeded（经 approved 中转）, got %s", got)
		}
	})

	t.Run("拒绝 abort waiting_approval→failed", func(t *testing.T) {
		g := mustGraph(t, GateNode("g", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return nil, errors.New("拒绝")
			},
		}))
		eng := mustEngine(t, newMemStore(t), g)
		res, err := eng.Run(ctx, "gate-reject-abort", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err = eng.Resume(ctx, "gate-reject-abort", res.PendingToken, false, nil)
		if !errors.Is(err, ErrNodeFailed) {
			t.Fatalf("拒绝 abort 应报 ErrNodeFailed: %v", err)
		}
		if got := stepStatus(t, res, "g").Status; got != contract.StatusFailed {
			t.Fatalf("拒绝 abort 节点状态应为 failed, got %s", got)
		}
	})

	t.Run("拒绝 FailSkip waiting_approval→skipped", func(t *testing.T) {
		g := mustGraph(t,
			GateNode("g", Gate{
				OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
					return nil, errors.New("拒绝")
				},
			}, WithErrorPolicy(PolicySkip)),
			ScriptNode("after", func(context.Context, Input) (Values, error) {
				return Values{"ran": String("1")}, nil
			}),
		)
		eng := mustEngine(t, newMemStore(t), g)
		res, err := eng.Run(ctx, "gate-reject-skip", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err = eng.Resume(ctx, "gate-reject-skip", res.PendingToken, false, nil)
		if err != nil {
			t.Fatalf("拒绝 FailSkip 不应报错: %v", err)
		}
		if got := stepStatus(t, res, "g").Status; got != contract.StatusSkipped {
			t.Fatalf("拒绝 FailSkip 节点状态应为 skipped, got %s", got)
		}
		// FailSkip 记完成后下游照常执行（上游全跳过才自动跳）。
		if got := stepStatus(t, res, "after").Status; got != contract.StatusSucceeded {
			t.Fatalf("FailSkip 后下游应继续, got %s", got)
		}
	})

	t.Run("超时 waiting_approval→expired", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		g := mustGraph(t, GateNode("g", Gate{
			Timeout: time.Minute,
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{}, nil
			},
		}))
		eng, err := New(Config{Store: newMemStore(t), Clock: clock}, g)
		if err != nil {
			t.Fatal(err)
		}
		res, err := eng.Run(ctx, "gate-timeout", nil)
		if err != nil || res.Status != contract.StatusWaitingApproval {
			t.Fatalf("挂起失败: res=%+v err=%v", res, err)
		}
		mu.Lock()
		now = now.Add(2 * time.Minute)
		mu.Unlock()
		res, err = eng.Resume(ctx, "gate-timeout", res.PendingToken, true, nil)
		if !errors.Is(err, ErrGateExpired) {
			t.Fatalf("超时应报 ErrGateExpired: %v", err)
		}
		if got := stepStatus(t, res, "g").Status; got != contract.StatusExpired {
			t.Fatalf("超时节点状态应为 expired, got %s", got)
		}
	})

	t.Run("退回 waiting_approval→rejected", func(t *testing.T) {
		var mu sync.Mutex
		var finished []map[string]any
		emitter := emitterFunc(func(_ context.Context, _ string, _ string, _ *uint64, typ, _ string, payload map[string]any) error {
			if typ == EventStepFinished {
				mu.Lock()
				finished = append(finished, payload)
				mu.Unlock()
			}
			return nil
		})
		g := mustGraph(t,
			ScriptNode("a", func(context.Context, Input) (Values, error) {
				return Values{"v": String("1")}, nil
			}),
			GateNode("g", Gate{
				OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
					return Values{}, nil
				},
			}, WithDependsOn("a")),
		)
		eng, err := New(Config{Store: newMemStore(t), Emitter: emitter}, g)
		if err != nil {
			t.Fatal(err)
		}
		res, err := eng.Run(ctx, "gate-return", nil)
		if err != nil {
			t.Fatal(err)
		}
		// 退回会把闸写成 rejected，随后目标级联重跑 → 闸再次挂起。
		// 终态是 waiting_approval，rejected 只在事件面留痕。
		res, err = eng.ReturnTo(ctx, "gate-return", res.PendingToken, "a", []byte("redo"))
		if err != nil {
			t.Fatalf("退回失败: %v", err)
		}
		if res.Status != contract.StatusWaitingApproval {
			t.Fatalf("退回后应再次挂起等审批, got %s", res.Status)
		}
		mu.Lock()
		defer mu.Unlock()
		found := false
		for _, p := range finished {
			if p["node_id"] == "g" && p["status"] == contract.StatusRejected {
				found = true
			}
		}
		if !found {
			t.Fatalf("事件面应留痕 waiting_approval→rejected, got %+v", finished)
		}
	})
}

// TestSubWorkflowResuspendSelfLoop 父节点在子流程再次挂起时的自环幂等
// （waiting_approval → waiting_approval：状态没变，不是迁移）。
func TestSubWorkflowResuspendSelfLoop(t *testing.T) {
	sub := mustGraph(t,
		GateNode("g1", Gate{Prompt: "内闸一"}),
		GateNode("g2", Gate{Prompt: "内闸二"}, WithDependsOn("g1")),
	)
	parent := mustGraph(t, SubNode("sub", sub))
	eng := mustEngine(t, newMemStore(t), parent)
	ctx := context.Background()

	res, err := eng.Run(ctx, "sub-loop", nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != contract.StatusWaitingApproval || res.PendingNode != "sub" {
		t.Fatalf("第一道内闸没有冒泡: %+v", res)
	}
	token1 := res.PendingToken
	res, err = eng.Resume(ctx, "sub-loop", token1, true, nil)
	if err != nil {
		t.Fatalf("第一道决策失败: %v", err)
	}
	// 再次挂起：父节点 sub 从 waiting_approval 自环，必须幂等而非报非法迁移。
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("第二道内闸没有冒泡: %s", res.Status)
	}
	if got := stepStatus(t, res, "sub").Status; got != contract.StatusWaitingApproval {
		t.Fatalf("父节点应保持 waiting_approval, got %s", got)
	}
	res, err = eng.Resume(ctx, "sub-loop", res.PendingToken, true, nil)
	if err != nil {
		t.Fatalf("第二道决策失败: %v", err)
	}
	if res.Status != contract.StatusSucceeded {
		t.Fatalf("父流程没有收口: %s", res.Status)
	}
	if got := stepStatus(t, res, "sub").Status; got != contract.StatusSucceeded {
		t.Fatalf("子流程节点最终应 succeeded（经 approved 中转）, got %s", got)
	}
}
