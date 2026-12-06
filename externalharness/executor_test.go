package externalharness

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/delegate/delegatetest"
)

func TestExecutorConformanceResumable(t *testing.T) {
	delegatetest.Run(t, conformanceFactory(true))
}

func TestExecutorConformanceOneShot(t *testing.T) {
	delegatetest.Run(t, conformanceFactory(false))
}

func TestNewRejectsNilAdapter(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("nil Adapter 被放行")
	}
}

func TestStartTimeoutIsNotCompletion(t *testing.T) {
	adapter := &fakeAdapter{scenario: "sleep", policy: delegate.ResumeUnsupported, timeout: 100 * time.Millisecond}
	ex := mustExecutor(t, adapter)

	receipt, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("超时应是合法结果而不是 error：%v", err)
	}
	if receipt.Status != delegate.StatusFailed {
		t.Fatalf("超时回执状态 %q，期望 failed", receipt.Status)
	}
	if result.Lifecycle != delegate.LifecycleTimeout {
		t.Fatalf("超时生命周期 %q，期望 timeout", result.Lifecycle)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("超时前的工作未完成，必须报 partial（kernel v0.81.1 起 Completeness 与 Lifecycle 正交），得到 %q", result.Completeness)
	}
	if len(result.Missing) == 0 {
		t.Fatal("超时的 partial 结果必须带缺失面")
	}
}

func TestCancelStopsRunningAttempt(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	adapter := &fakeAdapter{
		scenario:    "sleep",
		policy:      delegate.ResumeUnsupported,
		timeout:     10 * time.Second,
		startedFile: started,
	}
	ex := mustExecutor(t, adapter)

	type outcome struct {
		result delegate.Result
		err    error
	}
	ch := make(chan outcome, 1)
	async.GoSafe(func() {
		_, result, err := ex.Start(context.Background(), ref(), request())
		ch <- outcome{result: result, err: err}
	})

	waitFile(t, started, 5*time.Second)
	if err := ex.Cancel(context.Background(), ref()); err != nil {
		t.Fatalf("取消失败：%v", err)
	}

	select {
	case got := <-ch:
		if got.err != nil {
			t.Fatalf("取消应是合法结果而不是 error：%v", got.err)
		}
		if got.result.Lifecycle != delegate.LifecycleCancelled {
			t.Fatalf("取消后的生命周期 %q，期望 cancelled", got.result.Lifecycle)
		}
		if got.result.Completeness != delegate.CompletenessPartial {
			t.Fatalf("取消前的工作未完成，必须报 partial，得到 %q", got.result.Completeness)
		}
		if len(got.result.Missing) == 0 {
			t.Fatal("取消的 partial 结果必须带缺失面")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("取消后执行未收敛（进程组没有被收掉）")
	}
}

func TestTruncatedOutputCannotBeFull(t *testing.T) {
	adapter := &fakeAdapter{
		scenario:  "truncate",
		policy:    delegate.ResumeUnsupported,
		timeout:   10 * time.Second,
		maxStdout: 1024,
	}
	ex := mustExecutor(t, adapter)

	_, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("截断应是合法结果而不是 error：%v", err)
	}
	if result.Lifecycle != delegate.LifecycleCompleted {
		t.Fatalf("截断场景的生命周期 %q，期望 completed", result.Lifecycle)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("截断不得报完整成功，得到 %q", result.Completeness)
	}
	if len(result.Missing) == 0 {
		t.Fatal("partial 结果必须带缺失面")
	}
}

func TestUnparseableOutputBecomesFailed(t *testing.T) {
	adapter := &fakeAdapter{scenario: "exit1", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second}
	ex := mustExecutor(t, adapter)

	receipt, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("非零退出且有 stderr 时应合成失败结果而不是 error：%v", err)
	}
	if receipt.Status != delegate.StatusFailed || result.Lifecycle != delegate.LifecycleFailed {
		t.Fatalf("退出失败的生命周期 %q / 回执 %q，期望 failed", result.Lifecycle, receipt.Status)
	}
	if result.Reason == "" {
		t.Fatal("失败结果必须带原因")
	}
}

func TestInvalidAdapterResultIsRejected(t *testing.T) {
	adapter := &fakeAdapter{scenario: "invalid", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second}
	ex := mustExecutor(t, adapter)

	if _, _, err := ex.Start(context.Background(), ref(), request()); err == nil {
		t.Fatal("Adapter 产出的不自洽结果被放行（partial 无缺失面）")
	}
}

func TestUnsupportedCapabilityNeverRuns(t *testing.T) {
	adapter := &fakeAdapter{scenario: "completed", policy: delegate.ResumeUnsupported, ran: &atomic.Bool{}}
	ex := mustExecutor(t, adapter)

	req := delegate.Request{Goal: "需要未声明能力", Needs: []delegate.Capability{"capability-not-provided"}}
	if _, _, err := ex.Start(context.Background(), ref(), req); !errors.Is(err, delegate.ErrUnsupported) {
		t.Fatalf("能力缺失应返回 ErrUnsupported，得到 %v", err)
	}
	if adapter.ran.Load() {
		t.Fatal("能力判定失败后仍构造了执行规格")
	}
}

func TestCancelUnknownAttemptIsNoop(t *testing.T) {
	adapter := &fakeAdapter{scenario: "completed", policy: delegate.ResumeUnsupported}
	ex := mustExecutor(t, adapter)
	if err := ex.Cancel(context.Background(), ref()); err != nil {
		t.Fatalf("取消不存在的尝试不应报错：%v", err)
	}
}

// conformanceFactory 把 fakeAdapter 接进 kernel 的共享契约套件。
func conformanceFactory(resumable bool) delegatetest.Factory {
	policy := delegate.ResumeUnsupported
	if resumable {
		policy = delegate.ResumeSameSession
	}
	return func(scenario delegatetest.Scenario) delegatetest.Fixture {
		ran := &atomic.Bool{}
		adapter := &fakeAdapter{
			scenario: string(scenario),
			policy:   policy,
			timeout:  10 * time.Second,
			ran:      ran,
		}
		ex, err := New(adapter)
		if err != nil {
			panic(err) // fakeAdapter 非 nil，构造失败属测试装配缺陷
		}
		return delegatetest.Fixture{Executor: ex, Ran: ran.Load}
	}
}

func mustExecutor(t *testing.T, adapter Adapter) *Executor {
	t.Helper()
	ex, err := New(adapter)
	if err != nil {
		t.Fatalf("装配执行器失败：%v", err)
	}
	return ex
}

func request() delegate.Request {
	return delegate.Request{Goal: "执行一次外部审查", Needs: []delegate.Capability{delegatetest.CapStructuredOutput}}
}

func ref() delegate.ExecutionRef {
	return delegate.ExecutionRef{Execution: "exec-1", Attempt: 1, Token: "token-1"}
}

func waitFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待子进程启动标记超时：%s", path)
}

// fakeAdapter 用当前测试二进制当 Harness：跨平台、无外部依赖。
type fakeAdapter struct {
	scenario    string
	policy      delegate.ResumePolicy
	timeout     time.Duration
	maxStdout   int
	startedFile string
	ran         *atomic.Bool
}

func (f *fakeAdapter) ID() string { return "fake" }

func (f *fakeAdapter) Version(context.Context) (string, error) { return "test", nil }

func (f *fakeAdapter) Health(context.Context) error { return nil }

func (f *fakeAdapter) Offer() delegate.Offer {
	provides := []delegate.Capability{delegatetest.CapStructuredOutput}
	if f.policy != delegate.ResumeUnsupported {
		provides = append(provides, delegatetest.CapSessionResume)
	}
	return delegate.Offer{Name: "fake", Provides: provides}
}

func (f *fakeAdapter) ResumePolicy() delegate.ResumePolicy { return f.policy }

func (f *fakeAdapter) Invocation(context.Context, delegate.Request) (Invocation, error) {
	if f.ran != nil {
		f.ran.Store(true)
	}
	// 套件场景 → 子进程脚本：partial 靠截断、timeout 靠睡眠、failed 靠退出码，
	// 让 Executor 用真实进程事实（而不是 Adapter 自报）产出对应结果。
	script := f.scenario
	timeout := f.timeout
	maxStdout := f.maxStdout
	switch f.scenario {
	case "failed":
		script = "exit1"
	case "partial":
		script = "truncate"
		maxStdout = 1024
	case "timeout":
		script = "sleep"
		timeout = 100 * time.Millisecond
	case "no_usage":
		script = "completed"
	}
	env := []string{
		"EXTERNALHARNESS_HELPER=1",
		"EXTERNALHARNESS_SCENARIO=" + script,
	}
	if f.startedFile != "" {
		env = append(env, "EXTERNALHARNESS_STARTED_FILE="+f.startedFile)
	}
	return Invocation{
		Argv:      []string{os.Args[0], "-test.run=^TestHelperProcess$"},
		Env:       env,
		Timeout:   timeout,
		MaxStdout: maxStdout,
	}, nil
}

func (f *fakeAdapter) Parse(Invocation, RunOutput) (delegate.Receipt, delegate.Result, error) {
	switch f.scenario {
	case "completed", "no_usage":
		return delegate.Receipt{Status: delegate.StatusCompleted, Summary: "done"},
			delegate.Result{
				Lifecycle:    delegate.LifecycleCompleted,
				Completeness: delegate.CompletenessFull,
				Certainty:    delegate.CertaintyKnown,
			}, nil
	case "refused":
		return delegate.Receipt{Status: delegate.StatusRefused, Failure: "policy"},
			delegate.Result{
				Lifecycle:    delegate.LifecycleRejected,
				Completeness: delegate.CompletenessFull,
				Certainty:    delegate.CertaintyKnown,
				Reason:       "policy",
			}, nil
	case "invalid":
		// completed + partial 但没有缺失面：必须被 Executor 拒绝。
		return delegate.Receipt{Status: delegate.StatusCompleted, Summary: "done"},
			delegate.Result{
				Lifecycle:    delegate.LifecycleCompleted,
				Completeness: delegate.CompletenessPartial,
				Certainty:    delegate.CertaintyKnown,
			}, nil
	case "partial", "truncate":
		// 完整成功由 Executor 按截断事实改判 partial。
		return delegate.Receipt{Status: delegate.StatusCompleted, Summary: "done"},
			delegate.Result{
				Lifecycle:    delegate.LifecycleCompleted,
				Completeness: delegate.CompletenessFull,
				Certainty:    delegate.CertaintyKnown,
			}, nil
	default:
		return delegate.Receipt{}, delegate.Result{}, errors.New("fake: 该场景不产出可解析结果")
	}
}

// TestHelperProcess 被子进程复用：父测试进程不设 EXTERNALHARNESS_HELPER，直接返回。
func TestHelperProcess(t *testing.T) {
	if os.Getenv("EXTERNALHARNESS_HELPER") != "1" {
		return
	}
	switch os.Getenv("EXTERNALHARNESS_SCENARIO") {
	case "completed":
		fmt.Fprint(os.Stdout, `{"status":"completed"}`)
		os.Exit(0)
	case "refused":
		fmt.Fprint(os.Stdout, `{"status":"refused"}`)
		os.Exit(0)
	case "sleep":
		if path := os.Getenv("EXTERNALHARNESS_STARTED_FILE"); path != "" {
			_ = os.WriteFile(path, []byte("1"), 0o600)
		}
		time.Sleep(30 * time.Second)
		os.Exit(0)
	case "truncate":
		for i := 0; i < 10_000; i++ {
			fmt.Fprint(os.Stdout, "x")
		}
		os.Exit(0)
	case "exit1":
		fmt.Fprint(os.Stderr, "boom")
		os.Exit(1)
	default:
		os.Exit(2)
	}
}
