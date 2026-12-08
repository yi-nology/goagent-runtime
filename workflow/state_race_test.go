package workflow

// state_race_test.go —— runState 并发纪律的自证（issue #128）。
//
// 病灶：workflow/state.go 声明「全部字段由 mu 保护」，但 engine.go 多处
// 无锁读写 runState 字段（Resume / ReturnTo / resumeGate / resumeSub /
// applySubResult / Run）——声明与实现不一致。当前实害＝否（每个入口
// loadState 新建 st，同 runID 并发由宿主串行化约束），但一旦宿主绕过
// 串行化、或有人在 execute 窗口外并发调用这些路径，就是真数据竞态。
//
// 本用例把「声明」变成**机器可判**的东西：同一份 runState 被并发读写时，
// -race 必须全绿。

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/storage"
)

// TestRunStateConcurrentAccessIsRaceFree 同一份 runState 的**读面与写面**
// 并发时不得有数据竞争。
//
// 写面：commit（改 status/seq/done）；读面：计划面（snapshotForPlan）与
// 挂起/状态/输入读面（pending / statusValue / inputValue / statusView）。
//
// 反向验证：把 snapshotForPlan 的锁去掉（修前形态）⇒ 本用例在 -race 下
// 报出数据竞争（st.status / st.done：写面在 commit 里加锁写，读面无锁读）。
func TestRunStateConcurrentAccessIsRaceFree(t *testing.T) {
	store := storage.NewMem().Checkpoints()
	g := mustGraph(t, ScriptNode("s1", func(context.Context, Input) (Values, error) {
		return Values{"v": String("x")}, nil
	}))
	eng, err := New(Config{Store: store}, g)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// 先落一份快照，让 loadState 能还原出状态。
	if _, err := eng.Run(ctx, "race-run", nil); err != nil {
		t.Fatalf("首次执行失败: %v", err)
	}
	st, exists, err := eng.loadState(ctx, "race-run")
	if !exists || err != nil {
		t.Fatalf("读回状态失败: exists=%v err=%v", exists, err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	// 写面：提交快照（加锁写 status/seq/done）。
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = eng.commit(ctx, st, contract.StatusRunning)
		}
	}()
	// 读面：计划面与状态读面（修前是无锁直读字段）。
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = st.snapshotForPlan()
			_ = st.pending()
			_ = st.statusValue()
			_ = st.inputValue()
			_ = st.statusView()
		}
	}()
	wg.Wait()
}

// TestConcurrentResumeAndRunSameRunID 同一 runID 的 Resume 与 Run 并发：
// 两个入口各自 loadState（各有各的状态），快照写入由 kernel StoreCAS 的
// 序号判据裁决——本用例断言「不崩、不数据竞争、失败是可判的冲突」。
//
// 这是 issue #128 点名的「直觉上容易写的形态」：宿主绕过串行化并发调用
// Resume 与 Run。走切片 1（逐点补锁）后应全绿。
func TestConcurrentResumeAndRunSameRunID(t *testing.T) {
	store := storage.NewMem().Checkpoints()
	g := mustGraph(t, GateNode("approve", Gate{
		Prompt: "并发审批",
		OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
			return Values{}, nil
		},
	}))
	eng, err := New(Config{Store: store}, g)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "concurrent-run", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("首次挂起失败: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	var wg sync.WaitGroup
	wg.Add(2)
	errs := make([]error, 2)
	go func() {
		defer wg.Done()
		_, errs[0] = eng.Resume(ctx, "concurrent-run", token, true, nil)
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = eng.Run(ctx, "concurrent-run", nil)
	}()
	wg.Wait()

	// 并发下失败是可判的冲突/状态漂移，不是不该出现的形态。
	legal := []error{
		checkpoint.ErrStaleSeq,
		ErrNotAwaiting,
		ErrStaleDecision,
		ErrTerminal,
		ErrBlocked,
		ErrAwaitingDecision,
		ErrGateExpired,
	}
	for i, err := range errs {
		if err == nil {
			continue
		}
		ok := false
		for _, l := range legal {
			if errors.Is(err, l) {
				ok = true
				break
			}
		}
		if !ok {
			t.Fatalf("并发入口 %d 报出意料之外的错误: %v", i, err)
		}
	}
}
