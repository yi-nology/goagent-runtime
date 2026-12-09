package cluster

// workererror_test.go —— worker 失败观测出口与节流的自证（issue #127）。
//
// 病灶（issue 原文）：任务板 List 失败被当成「无任务」静默吞掉 ⇒ PG 抖动时
// 整个集群集体空转，零日志零信号；结果收场 Finish 失败裸 return ⇒ 同一任务
// 跨副本无限重试，没有任何观测面能发现（Observer 只看事件面，这两类失败
// 不产生事件）。
//
// 本用例用 fake 注入**持续失败**，断言：回调被调（错误文本能复现症状）、
// 失败被节流（不刷屏）、worker 仍按纪律（读不到任务板就不认领；收场失败
// 不被吞 ⇒ 任务保持可恢复）。

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oekit/pkg/timex/clocktest"

	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/pgstore"
)

// errBoardDown 任务板读面故障（fake 注入的持续失败）。
var errBoardDown = errors.New("pg: 任务板读取失败（连接被重置）")

// errFinishDown 收场面故障（fake 注入的持续失败）。
var errFinishDown = errors.New("pg: 收场事务提交失败")

// fakeBoard 任务板 fake：List 恒失败；Claim/Release/Complete/Renew 记调用
// （用来断言「读不到任务板就不去认领」）。
type fakeBoard struct {
	listErr  error
	claims   int
	releases int
}

func (b *fakeBoard) List(ctx context.Context) ([]taskboard.Task, error) {
	if b.listErr != nil {
		return nil, b.listErr
	}
	return nil, nil
}

func (b *fakeBoard) Claim(ctx context.Context, id taskboard.TaskID, agent taskboard.AgentID, req taskboard.ClaimRequest) (taskboard.Task, error) {
	b.claims++
	return taskboard.Task{}, nil
}

func (b *fakeBoard) Release(ctx context.Context, id taskboard.TaskID, token string) error {
	b.releases++
	return nil
}

func (b *fakeBoard) Complete(ctx context.Context, id taskboard.TaskID, token string) error {
	return nil
}

func (b *fakeBoard) Renew(ctx context.Context, id taskboard.TaskID, token string, req taskboard.ClaimRequest) (taskboard.Task, error) {
	return taskboard.Task{}, nil
}

// fakeFinisher 收场面 fake：Finish 按注入的 err 返回（恒失败 = 持续失败）。
type fakeFinisher struct {
	err   error
	calls int
}

func (f *fakeFinisher) Finish(ctx context.Context, req pgstore.FinishRequest) error {
	f.calls++
	return f.err
}

// workerErrCall 一次回调的记录。
type workerErrCall struct {
	err   error
	phase string
}

// errRecorder 回调记录器（并发安全）。
type errRecorder struct {
	mu    sync.Mutex
	calls []workerErrCall
}

func (r *errRecorder) onError(err error, phase string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, workerErrCall{err: err, phase: phase})
}

func (r *errRecorder) snapshot() []workerErrCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]workerErrCall, len(r.calls))
	copy(out, r.calls)
	return out
}

// TestWorkerListFailureIsReported 任务板 List 持续失败必须上报（否则集群
// 集体空转而外部零信号），且错误文本能复现症状。
func TestWorkerListFailureIsReported(t *testing.T) {
	rec := &errRecorder{}
	board := &fakeBoard{listErr: errBoardDown}
	env := &execEnv{
		board:        board,
		workerErrors: newWorkerErrorSink(rec.onError, time.Minute),
	}

	task, ok := claimReadyTask(context.Background(), env, taskboard.AgentID("agent-1"), time.Minute)
	if ok {
		t.Fatalf("任务板读不到任务时不得认领任务")
	}
	if task.ID != "" {
		t.Fatalf("认领失败时不得返回任务：got %q", task.ID)
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("任务板读失败必须上报：期望 1 次回调，got %d", len(calls))
	}
	if calls[0].phase != phaseWorkerList {
		t.Fatalf("失败阶段词表不对：got %q want %q", calls[0].phase, phaseWorkerList)
	}
	if !strings.Contains(calls[0].err.Error(), errBoardDown.Error()) {
		t.Fatalf("上报的错误必须带原始故障：got %q", calls[0].err.Error())
	}
	// 纪律不变：读不到任务板就不去认领（不猜、不乱认）。
	if board.claims != 0 {
		t.Fatalf("读不到任务板时不得发起认领：got %d 次", board.claims)
	}
}

// TestWorkerListFailureIsThrottled 同一处连续失败必须被节流（不刷屏），
// 但「在持续失败」仍看得见（退避到期再报，且带累计次数）。
func TestWorkerListFailureIsThrottled(t *testing.T) {
	rec := &errRecorder{}
	board := &fakeBoard{listErr: errBoardDown}
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	sink := newWorkerErrorSinkAt(rec.onError, time.Minute, clock.Now)
	env := &execEnv{board: board, workerErrors: sink}

	// 连打 5 拍：List 恒失败。
	for i := 0; i < 5; i++ {
		if _, ok := claimReadyTask(context.Background(), env, taskboard.AgentID("agent-1"), time.Minute); ok {
			t.Fatalf("第 %d 拍不该认领到任务", i)
		}
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("连续失败必须被节流：期望 1 次回调，got %d", len(calls))
	}
	if !strings.Contains(calls[0].err.Error(), "连续失败 1 次") {
		t.Fatalf("上报文本必须带连续失败计数：got %q", calls[0].err.Error())
	}

	// 退避窗口内再失败 ⇒ 仍不回调（不刷屏）。
	if _, ok := claimReadyTask(context.Background(), env, taskboard.AgentID("agent-1"), time.Minute); ok {
		t.Fatalf("不该认领到任务")
	}
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("退避窗口内不得再回调：期望仍 1 次，got %d", got)
	}

	// 退避到期 ⇒ 再报一次，且累计次数继续累加（宿主看得见「在持续失败」）。
	clock.Advance(2 * time.Minute)
	if _, ok := claimReadyTask(context.Background(), env, taskboard.AgentID("agent-1"), time.Minute); ok {
		t.Fatalf("不该认领到任务")
	}
	calls = rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("退避到期必须再报一次：期望 2 次回调，got %d", len(calls))
	}
	if !strings.Contains(calls[1].err.Error(), "连续失败 7 次") {
		t.Fatalf("上报文本必须带累计失败次数：got %q", calls[1].err.Error())
	}
}

// TestWorkerFinishFailureIsReportedAndNotSwallowed 结果收场持续失败必须上报，
// 且错误**不被吞**（上抛 ⇒ 任务保持可恢复、等接管重跑）。
func TestWorkerFinishFailureIsReportedAndNotSwallowed(t *testing.T) {
	rec := &errRecorder{}
	fin := &fakeFinisher{err: errFinishDown}
	env := &execEnv{
		finisher:     fin,
		workerErrors: newWorkerErrorSink(rec.onError, time.Minute),
	}

	err := finishResult(context.Background(), env, pgstore.FinishRequest{
		TaskID: "session-1",
		Token:  "tok-1",
	}, "session-1")
	if err == nil {
		t.Fatalf("收场失败必须上抛（不得静默吞掉）")
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("收场失败必须上报：期望 1 次回调，got %d", len(calls))
	}
	if calls[0].phase != phaseWorkerFinish {
		t.Fatalf("失败阶段词表不对：got %q want %q", calls[0].phase, phaseWorkerFinish)
	}
	if !strings.Contains(calls[0].err.Error(), errFinishDown.Error()) {
		t.Fatalf("上报的错误必须带原始故障：got %q", calls[0].err.Error())
	}

	// 连续失败：收场每次都真调（纪律不变：失败不被吞），但回调被节流。
	for i := 0; i < 3; i++ {
		if err := finishResult(context.Background(), env, pgstore.FinishRequest{
			TaskID: "session-1",
			Token:  "tok-1",
		}, "session-1"); err == nil {
			t.Fatalf("第 %d 次收场失败必须上抛", i)
		}
	}
	if fin.calls != 4 {
		t.Fatalf("收场每次都必须真调（不因观测而跳过）：got %d 次", fin.calls)
	}
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("连续收场失败必须被节流：期望 1 次回调，got %d", got)
	}
}

// TestWorkerErrorCountResetsAfterSuccess 成功一次即清零 ⇒ 下次失败立刻上报
// （连续失败计数只统计「连着失败」的那一段）。
func TestWorkerErrorCountResetsAfterSuccess(t *testing.T) {
	rec := &errRecorder{}
	fin := &fakeFinisher{err: errFinishDown}
	env := &execEnv{
		finisher:     fin,
		workerErrors: newWorkerErrorSink(rec.onError, time.Minute),
	}

	if err := finishResult(context.Background(), env, pgstore.FinishRequest{TaskID: "s1"}, "s1"); err == nil {
		t.Fatalf("收场失败必须上抛")
	}
	// 收场成功 ⇒ 清零。
	fin.err = nil
	if err := finishResult(context.Background(), env, pgstore.FinishRequest{TaskID: "s1"}, "s1"); err != nil {
		t.Fatalf("收场成功不该报错：%v", err)
	}
	// 再次失败 ⇒ 立刻上报（计数从 1 重新开始）。
	fin.err = errFinishDown
	if err := finishResult(context.Background(), env, pgstore.FinishRequest{TaskID: "s1"}, "s1"); err == nil {
		t.Fatalf("收场失败必须上抛")
	}
	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("成功清零后再次失败必须立刻上报：期望 2 次回调，got %d", len(calls))
	}
	if !strings.Contains(calls[1].err.Error(), "连续失败 1 次") {
		t.Fatalf("清零后计数必须从 1 重新开始：got %q", calls[1].err.Error())
	}
}

// TestWorkerErrorPerSessionIsolation 不同会话的连续失败各自计数（宿主能分辨
// 是哪一单在反复失败）。
func TestWorkerErrorPerSessionIsolation(t *testing.T) {
	rec := &errRecorder{}
	fin := &fakeFinisher{err: errFinishDown}
	env := &execEnv{
		finisher:     fin,
		workerErrors: newWorkerErrorSink(rec.onError, time.Minute),
	}
	if err := finishResult(context.Background(), env, pgstore.FinishRequest{TaskID: "s1"}, "s1"); err == nil {
		t.Fatalf("收场失败必须上抛")
	}
	if err := finishResult(context.Background(), env, pgstore.FinishRequest{TaskID: "s2"}, "s2"); err == nil {
		t.Fatalf("收场失败必须上抛")
	}
	if got := len(rec.snapshot()); got != 2 {
		t.Fatalf("不同会话的失败必须各自上报：期望 2 次回调，got %d", got)
	}
}
