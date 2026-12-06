package control_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/controlplane"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/control"
)

const testSession = "sess-1"

func testCmd(id string, typ controlplane.CommandType, gen uint64) controlplane.Command {
	cmd := controlplane.Command{
		ID:                 id,
		Type:               typ,
		ExpectedGeneration: gen,
		Operator:           "operator",
		Basis:              "test",
	}
	cmd.Target.RunID = testSession
	switch typ {
	case controlplane.ActionRetry, controlplane.ActionReopen, controlplane.ActionRerunFrom:
		cmd.Target.StepID = "step-1"
	}
	return cmd
}

func newController(t *testing.T, store control.Store) *control.Controller {
	t.Helper()
	ctrl, err := control.New(store)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return ctrl
}

func mustDeclare(t *testing.T, ctrl *control.Controller) {
	t.Helper()
	if err := ctrl.Declare(context.Background(), testSession, controlplane.FullCommandSupport()); err != nil {
		t.Fatalf("Declare: %v", err)
	}
}

func mustState(t *testing.T, ctrl *control.Controller) control.State {
	t.Helper()
	st, err := ctrl.State(context.Background(), testSession)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	return st
}

func submit(t *testing.T, ctrl *control.Controller, req control.Request, opts control.SubmitOptions) controlplane.Decision {
	t.Helper()
	dec, err := ctrl.Submit(context.Background(), req, opts)
	if err != nil {
		t.Fatalf("Submit(%s): %v", req.Command.ID, err)
	}
	return dec
}

func TestDeclareFailClosedAndCapability(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	ctx := context.Background()

	// 未声明能力 = 全不支持（fail-closed）。
	dec := submit(t, ctrl, control.Request{
		Command: testCmd("p0", controlplane.ActionPause, 1),
	}, control.SubmitOptions{AtSafePoint: true})
	if dec.Outcome != controlplane.DecisionRejectedUnsupported {
		t.Fatalf("未声明能力应 rejected_unsupported: %+v", dec)
	}

	mustDeclare(t, ctrl)
	dec = submit(t, ctrl, control.Request{
		Command: testCmd("p1", controlplane.ActionPause, 1),
	}, control.SubmitOptions{AtSafePoint: true})
	if dec.Outcome != controlplane.DecisionAccepted {
		t.Fatalf("声明后 Pause 应 accepted: %+v", dec)
	}
	if st := mustState(t, ctrl); st.Epoch != 2 || st.PauseRequested != "p1" {
		t.Fatalf("接受指令后状态不对: %+v", st)
	}
	if _, err := ctrl.State(ctx, "missing"); !errors.Is(err, control.ErrNotFound) {
		t.Fatalf("未知会话应 ErrNotFound: %v", err)
	}
}

func TestPauseDeferredAckAndResume(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)
	ctx := context.Background()

	// 非安全点 ⇒ accepted 但 deferred_at_safe_point。
	dec := submit(t, ctrl, control.Request{
		Command: testCmd("p1", controlplane.ActionPause, 1),
	}, control.SubmitOptions{AtSafePoint: false})
	if dec.Outcome != controlplane.DecisionDeferredAtSafePoint {
		t.Fatalf("非安全点 Pause 应 deferred: %+v", dec)
	}
	signals, err := ctrl.Poll(ctx, testSession)
	if err != nil {
		t.Fatal(err)
	}
	if len(signals) != 1 || signals[0].Type != agentloop.SignalPause || signals[0].ID != "p1" {
		t.Fatalf("Poll 应返回暂停信号: %+v", signals)
	}
	if err := ctrl.Ack(ctx, testSession, []string{"p1"}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	st := mustState(t, ctrl)
	if !st.Paused || st.PauseRequested != "" || st.PausedBy != "p1" {
		t.Fatalf("Ack 后暂停状态不对: %+v", st)
	}
	// 暂停后 Poll 仍返回暂停（新 Run 必须看得见）。
	signals, _ = ctrl.Poll(ctx, testSession)
	if len(signals) != 1 || signals[0].Type != agentloop.SignalPause {
		t.Fatalf("暂停态 Poll 应仍返回暂停: %+v", signals)
	}
	// 同代次再次 Pause ⇒ 宿主状态冲突。
	if _, err := ctrl.Submit(ctx, control.Request{
		Command: testCmd("p2", controlplane.ActionPause, st.Epoch),
	}, control.SubmitOptions{AtSafePoint: true}); !errors.Is(err, control.ErrStateConflict) {
		t.Fatalf("暂停中再 Pause 应 ErrStateConflict: %v", err)
	}
	// Resume 清暂停。
	dec = submit(t, ctrl, control.Request{
		Command: testCmd("r1", controlplane.ActionResume, st.Epoch),
	}, control.SubmitOptions{AtSafePoint: true})
	if dec.Outcome != controlplane.DecisionAccepted {
		t.Fatalf("Resume 应 accepted: %+v", dec)
	}
	signals, _ = ctrl.Poll(ctx, testSession)
	if len(signals) != 0 {
		t.Fatalf("Resume 后不应再有控制信号: %+v", signals)
	}
}

func TestCancelSeals(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)
	ctx := context.Background()

	dec := submit(t, ctrl, control.Request{
		Command: testCmd("c1", controlplane.ActionCancel, 1),
	}, control.SubmitOptions{})
	if dec.Outcome != controlplane.DecisionAccepted {
		t.Fatalf("Cancel 应 accepted: %+v", dec)
	}
	st := mustState(t, ctrl)
	if !st.Cancelled || st.CancelledBy != "c1" || st.Epoch != 2 {
		t.Fatalf("取消状态不对: %+v", st)
	}
	signals, _ := ctrl.Poll(ctx, testSession)
	if len(signals) != 1 || signals[0].Type != agentloop.SignalCancel {
		t.Fatalf("Poll 应返回取消信号: %+v", signals)
	}
	if err := ctrl.Ack(ctx, testSession, []string{"c1"}); err != nil {
		t.Fatal(err)
	}
	// Ack 之后新 Run 仍要看得见取消（Poll 继续返回取消）。
	signals, _ = ctrl.Poll(ctx, testSession)
	if len(signals) != 1 || signals[0].Type != agentloop.SignalCancel {
		t.Fatalf("Ack 后取消信号应持续可见: %+v", signals)
	}
	// 取消封口：Pause / Steer 都 rejected_cancelled。
	for _, typ := range []controlplane.CommandType{controlplane.ActionPause, controlplane.ActionSteer} {
		req := control.Request{Command: testCmd("x-"+string(typ), typ, st.Epoch)}
		if typ == controlplane.ActionSteer {
			req.Content = "late"
		}
		dec := submit(t, ctrl, req, control.SubmitOptions{AtSafePoint: true})
		if dec.Outcome != controlplane.DecisionRejectedCancelled {
			t.Fatalf("%s 在取消后应 rejected_cancelled: %+v", typ, dec)
		}
	}
}

func TestTerminalAndReopen(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)

	dec := submit(t, ctrl, control.Request{
		Command: testCmd("p1", controlplane.ActionPause, 1),
	}, control.SubmitOptions{Terminal: true, AtSafePoint: true})
	if dec.Outcome != controlplane.DecisionRejectedTerminal {
		t.Fatalf("终局上 Pause 应 rejected_terminal: %+v", dec)
	}
	if st := mustState(t, ctrl); st.Epoch != 1 {
		t.Fatalf("被拒指令不应推进代次: %+v", st)
	}
	dec = submit(t, ctrl, control.Request{
		Command: testCmd("re1", controlplane.ActionReopen, 1),
	}, control.SubmitOptions{Terminal: true})
	if dec.Outcome != controlplane.DecisionAccepted {
		t.Fatalf("终局上 Reopen 应 accepted: %+v", dec)
	}
}

func TestDuplicateIdempotentAndIDConflict(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)
	ctx := context.Background()

	req := control.Request{
		Command: testCmd("s1", controlplane.ActionSteer, 1),
		Content: "look left",
	}
	dec := submit(t, ctrl, req, control.SubmitOptions{})
	if dec.Outcome != controlplane.DecisionAccepted {
		t.Fatalf("Steer 应 accepted: %+v", dec)
	}
	before := mustState(t, ctrl)

	// 同 ID 同内容重复投递：返回既有裁决，不重复入队/推进代次。
	dec2 := submit(t, ctrl, req, control.SubmitOptions{})
	if dec2 != dec {
		t.Fatalf("重复投递裁决不一致: %+v vs %+v", dec2, dec)
	}
	after := mustState(t, ctrl)
	if after.Epoch != before.Epoch || len(after.Queue) != len(before.Queue) {
		t.Fatalf("重复投递改变了状态: before=%+v after=%+v", before, after)
	}

	// 同 ID 异内容 ⇒ 幂等键复用。
	changed := req
	changed.Content = "look right"
	if _, err := ctrl.Submit(ctx, changed, control.SubmitOptions{}); !errors.Is(err, control.ErrIDConflict) {
		t.Fatalf("同 ID 异内容应 ErrIDConflict: %v", err)
	}
	changed = req
	changed.Command.Type = controlplane.ActionQueue
	if _, err := ctrl.Submit(ctx, changed, control.SubmitOptions{}); !errors.Is(err, control.ErrIDConflict) {
		t.Fatalf("同 ID 异类型应 ErrIDConflict: %v", err)
	}
}

func TestConcurrentSubmitSingleWinner(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)

	start := make(chan struct{})
	results := make(chan controlplane.Decision, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, id := range []string{"p1", "p2"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			dec, err := ctrl.Submit(context.Background(), control.Request{
				Command: testCmd(id, controlplane.ActionPause, 1),
			}, control.SubmitOptions{AtSafePoint: true})
			results <- dec
			errs <- err
		}(id)
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	accepted, stale := 0, 0
	for dec := range results {
		switch dec.Outcome {
		case controlplane.DecisionAccepted:
			accepted++
		case controlplane.DecisionRejectedStale:
			stale++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatalf("并发投递意外错误: %v", err)
		}
	}
	if accepted != 1 || stale != 1 {
		t.Fatalf("并发 Pause 结果 = accepted %d / stale %d，want 1/1", accepted, stale)
	}
	st := mustState(t, ctrl)
	if st.Epoch != 2 {
		t.Fatalf("代次应只前进一次: %+v", st)
	}
	if st.PauseRequested != "p1" && st.PauseRequested != "p2" {
		t.Fatalf("暂停请求应属于赢家: %+v", st)
	}
}

func TestQueueOps(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)
	ctx := context.Background()

	submit(t, ctrl, control.Request{
		Command: testCmd("q1", controlplane.ActionQueue, 1), Content: "first",
	}, control.SubmitOptions{})
	submit(t, ctrl, control.Request{
		Command: testCmd("q2", controlplane.ActionQueue, 2), Content: "second",
	}, control.SubmitOptions{})

	signals, _ := ctrl.Poll(ctx, testSession)
	if len(signals) != 2 || signals[0].ID != "q1" || signals[1].ID != "q2" {
		t.Fatalf("队列顺序不对: %+v", signals)
	}
	if err := ctrl.EditQueue(ctx, testSession, "q1", "first-edited", "op", "edit"); err != nil {
		t.Fatalf("EditQueue: %v", err)
	}
	if err := ctrl.MoveQueue(ctx, testSession, "q2", "q1", "op", "move"); err != nil {
		t.Fatalf("MoveQueue: %v", err)
	}
	items, err := ctrl.Queue(ctx, testSession)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0].ID != "q2" || items[1].ID != "q1" || items[1].Content != "first-edited" {
		t.Fatalf("队列编辑/排序不对: %+v", items)
	}
	if err := ctrl.DeleteQueue(ctx, testSession, "q2", "op", "delete"); err != nil {
		t.Fatalf("DeleteQueue: %v", err)
	}
	items, _ = ctrl.Queue(ctx, testSession)
	if len(items) != 1 || items[0].ID != "q1" {
		t.Fatalf("删除后队列不对: %+v", items)
	}
	if err := ctrl.DeleteQueue(ctx, testSession, "missing", "op", "delete"); !errors.Is(err, control.ErrQueueItemNotFound) {
		t.Fatalf("删不存在条目应 ErrQueueItemNotFound: %v", err)
	}
	if err := ctrl.MoveQueue(ctx, testSession, "q1", "missing", "op", "move"); !errors.Is(err, control.ErrQueueItemNotFound) {
		t.Fatalf("移到不存在目标应 ErrQueueItemNotFound: %v", err)
	}
}

func TestAckUnknownIsNoop(t *testing.T) {
	ctrl := newController(t, control.NewMemStore())
	mustDeclare(t, ctrl)
	before := mustState(t, ctrl)
	if err := ctrl.Ack(context.Background(), testSession, []string{"missing"}); err != nil {
		t.Fatalf("未知 Ack 应幂等: %v", err)
	}
	after := mustState(t, ctrl)
	if after.Version != before.Version {
		t.Fatalf("未知 Ack 改变了版本: before=%d after=%d", before.Version, after.Version)
	}
}

func TestFileStoreRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control.json")
	ctx := context.Background()

	fs1, err := control.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctrl1 := newController(t, fs1)
	mustDeclare(t, ctrl1)
	submit(t, ctrl1, control.Request{
		Command: testCmd("q1", controlplane.ActionQueue, 1), Content: "survive restart",
	}, control.SubmitOptions{})

	// 新进程：新 FileStore/Controller，状态从文件恢复。
	fs2, err := control.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctrl2 := newController(t, fs2)
	st := mustState(t, ctrl2)
	if len(st.Queue) != 1 || st.Queue[0].Content != "survive restart" {
		t.Fatalf("重启后队列未恢复: %+v", st)
	}
	signals, err := ctrl2.Poll(ctx, testSession)
	if err != nil {
		t.Fatal(err)
	}
	if len(signals) != 1 || signals[0].ID != "q1" {
		t.Fatalf("重启后未消费指令应可见: %+v", signals)
	}
	if err := ctrl2.Ack(ctx, testSession, []string{"q1"}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	items, _ := ctrl2.Queue(ctx, testSession)
	if len(items) != 0 {
		t.Fatalf("Ack 后队列应清空: %+v", items)
	}
}
