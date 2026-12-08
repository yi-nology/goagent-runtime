package container_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/delegate"

	"github.com/yi-nology/goagent-runtime/containerbackend"
	"github.com/yi-nology/goagent-runtime/externalharness"
	"github.com/yi-nology/goagent-runtime/externalharness/container"
)

type fakeSession struct {
	id string

	mu         sync.Mutex
	execCalls  []containerbackend.SessionCall
	result     backend.Result
	execErr    error
	block      bool
	destroyed  bool
	destroyErr error
	// execHook 自定义执行行为（可选）：拿到 ctx，自行决定返回什么。
	// 竞态窗口（ctx 在收尾瞬间被取消/到期）只能靠它复刻。
	execHook func(ctx context.Context) (backend.Result, error)
}

func (s *fakeSession) ID() string { return s.id }

func (s *fakeSession) Exec(ctx context.Context, call containerbackend.SessionCall) (backend.Result, error) {
	s.mu.Lock()
	s.execCalls = append(s.execCalls, call)
	block, result, execErr, hook := s.block, s.result, s.execErr, s.execHook
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	if block {
		<-ctx.Done()
		return backend.Result{}, ctx.Err()
	}
	return result, execErr
}

func (s *fakeSession) Destroy(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.destroyed = true
	return s.destroyErr
}

func (s *fakeSession) call() (containerbackend.SessionCall, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.execCalls) == 0 {
		return containerbackend.SessionCall{}, false
	}
	return s.execCalls[0], true
}

type fakeBackend struct {
	mu      sync.Mutex
	created containerbackend.SessionSpec
	session *fakeSession
}

func (b *fakeBackend) Create(_ context.Context, spec containerbackend.SessionSpec) (containerbackend.Session, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.created = spec
	if b.session == nil {
		b.session = &fakeSession{id: "sess-1"}
	}
	return b.session, nil
}

func TestNewRejectsIncompleteConfig(t *testing.T) {
	if _, err := container.New(container.Config{}); err == nil {
		t.Fatal("缺 Backend 应拒")
	}
	if _, err := container.New(container.Config{Backend: &fakeBackend{}}); err == nil {
		t.Fatal("缺 Spec 应拒")
	}
}

func TestRunnerExecutesInSession(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{id: "sess-1", result: backend.Result{OK: true, Stdout: "hello"}}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img@sha256:abc"}, nil
		},
		ResolveEnv: func(context.Context, externalharness.Invocation) ([]string, error) {
			return []string{"A=1"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := runner.Run(context.Background(), externalharness.Invocation{
		ExecutionID: "exec/1",
		Argv:        []string{"echo", "hi"},
		Dir:         "/work",
		Timeout:     time.Second,
		MaxStdout:   0,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.Stdout != "hello" || out.ExitCode != 0 || out.TimedOut || out.Cancelled {
		t.Fatalf("结果不对: %+v", out)
	}
	be.mu.Lock()
	spec := be.created
	be.mu.Unlock()
	if spec.Image != "img@sha256:abc" || !strings.HasPrefix(spec.ExecutionID, "harness-") {
		t.Fatalf("会话声明不对: %+v", spec)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("派生的 ExecutionID 不是合法标签: %v", err)
	}
	call, ok := be.session.call()
	if !ok {
		t.Fatal("没有调用 Exec")
	}
	if len(call.Args) != 2 || call.Args[0] != "echo" || call.Args[1] != "hi" {
		t.Fatalf("argv 不对: %v", call.Args)
	}
	if call.WorkDir != "/work" || len(call.Env) != 1 || call.Env[0] != "A=1" {
		t.Fatalf("调用声明不对: %+v", call)
	}
	if call.Budget.WallClock != time.Second {
		t.Fatalf("墙钟预算 = %s，want 1s", call.Budget.WallClock)
	}
	if !be.session.destroyed {
		t.Fatal("会话未销毁（泄漏）")
	}
}

func TestRunnerMapsTimeoutAndTruncation(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{
		id:     "sess-1",
		result: backend.Result{OK: false, Stdout: "0123456789", Detail: map[string]any{"budget_exceeded": "wall_clock"}},
	}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := runner.Run(context.Background(), externalharness.Invocation{
		ExecutionID: "exec-1", Argv: []string{"run"}, MaxStdout: 4,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !out.TimedOut || !out.StdoutTruncated || out.Stdout != "0123" {
		t.Fatalf("超时/截断映射不对: %+v", out)
	}
}

func TestRunnerMapsCancel(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{id: "sess-1", block: true}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var out externalharness.RunOutput
	var runErr error
	go func() {
		defer close(done)
		out, runErr = runner.Run(ctx, externalharness.Invocation{ExecutionID: "exec-1", Argv: []string{"run"}, Timeout: 10 * time.Second})
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-done
	if runErr == nil {
		t.Fatal("取消应上抛 ctx 错误")
	}
	if !out.Cancelled || out.TimedOut {
		t.Fatalf("取消映射不对: %+v", out)
	}
}

// TestRunnerStdoutTruncationKeepsRuneBoundary 是 stdout 截断的回归用例：
// 容器 stdout 是原始字节流，采集上限按字节切会把中文腰斩成非法 UTF-8
// （进事件面 / Trace 后不可读、不可 grep，issue #133）。
func TestRunnerStdoutTruncationKeepsRuneBoundary(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{id: "sess-1", result: backend.Result{OK: true, Stdout: "你好世界"}}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 4 字节上限：「你好」占 6 字节 ⇒ 切点落在「你」字中间 ⇒ 必须回退到 3 字节。
	out, err := runner.Run(context.Background(), externalharness.Invocation{
		ExecutionID: "exec-1", Argv: []string{"run"}, MaxStdout: 4,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !out.StdoutTruncated {
		t.Fatal("stdout 超限应带截断标记")
	}
	if !utf8.ValidString(out.Stdout) {
		t.Fatalf("截断后的 stdout 不是合法 UTF-8: %q", out.Stdout)
	}
	if out.Stdout != "你" {
		t.Fatalf("截断切点没对齐码点边界: %q", out.Stdout)
	}
}

// TestRunnerCompletionWinsOverLateCancel 是「完成瞬间 ctx 取消」的回归用例：
// 执行体**已经正常跑完**、结果已在手，但 ctx 恰在收尾瞬间被取消 ⇒ 不得把
// 一次已完成执行改判成 cancelled（issue #134）。
//
// 口径同 procx：waitErr == nil（进程自己跑完）时不看 ctx 的事后状态。
func TestRunnerCompletionWinsOverLateCancel(t *testing.T) {
	be := &fakeBackend{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	be.session = &fakeSession{
		id: "sess-1",
		execHook: func(context.Context) (backend.Result, error) {
			// 执行体跑完了（结果在手），就在这一刻 ctx 被取消。
			cancel()
			return backend.Result{OK: true, Stdout: "done"}, nil
		},
	}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := runner.Run(ctx, externalharness.Invocation{
		ExecutionID: "exec-1", Argv: []string{"run"},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.Cancelled {
		t.Fatalf("已跑完的执行被改判成 cancelled: %+v", out)
	}
	if out.TimedOut {
		t.Fatalf("已跑完的执行被改判成 timedout: %+v", out)
	}
	if out.ExitCode != 0 || out.Stdout != "done" {
		t.Fatalf("已完成的结果被改动: %+v", out)
	}
}

// TestRunnerCompletionWinsOverLateDeadline 是「完成瞬间 ctx 到期」的回归用例：
// 本地墙钟预算恰好在执行体收尾时到点，而执行体**自己正常跑完**并交回结果
// ⇒ 不得把这次已完成执行改判成 timeout（issue #134）。
func TestRunnerCompletionWinsOverLateDeadline(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{
		id: "sess-1",
		execHook: func(ctx context.Context) (backend.Result, error) {
			// 等墙钟到点（与真实后端的收场同一时点），然后交回成功结果。
			<-ctx.Done()
			return backend.Result{OK: true, Stdout: "done"}, nil
		},
	}
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := runner.Run(context.Background(), externalharness.Invocation{
		ExecutionID: "exec-1", Argv: []string{"run"}, Timeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.TimedOut {
		t.Fatalf("已跑完的执行被改判成 timedout: %+v", out)
	}
	if out.Cancelled {
		t.Fatalf("已跑完的执行被改判成 cancelled: %+v", out)
	}
	if out.ExitCode != 0 || out.Stdout != "done" {
		t.Fatalf("已完成的结果被改动: %+v", out)
	}
}

// e2eAdapter 端到端用例用的最小 Adapter：只拼 argv，Parse 把 stdout 当结论。
type e2eAdapter struct{}

func (*e2eAdapter) ID() string { return "e2e" }

func (*e2eAdapter) Version(context.Context) (string, error) { return "1", nil }

func (*e2eAdapter) Health(context.Context) error { return nil }

func (*e2eAdapter) Offer() delegate.Offer {
	return delegate.Offer{Name: "e2e", Provides: []delegate.Capability{"e2e"}}
}

func (*e2eAdapter) ResumePolicy() delegate.ResumePolicy { return delegate.ResumeUnsupported }

func (*e2eAdapter) Invocation(_ context.Context, _ delegate.Request) (externalharness.Invocation, error) {
	return externalharness.Invocation{Argv: []string{"run"}}, nil
}

func (*e2eAdapter) Parse(_ externalharness.Invocation, out externalharness.RunOutput) (delegate.Receipt, delegate.Result, error) {
	return delegate.Receipt{Status: delegate.StatusCompleted, Summary: out.Stdout},
		delegate.Result{
			Lifecycle:    delegate.LifecycleCompleted,
			Completeness: delegate.CompletenessFull,
			Certainty:    delegate.CertaintyKnown,
		}, nil
}

// TestExecutorExecutionIDReachesContainerSpec 是 **Executor → 容器 Runner** 的
// 端到端用例（issue #120）：执行身份必须从 kernel 的 delegate.ExecutionRef
// 一路透传到 Invocation 与 SessionSpec.ExecutionID——那才是容器 Runner 派生
// 稳定资源名/幂等键的输入（不接 ⇒ 幂等链路断路，每次执行都落在
// SessionSpec.ExecutionID="" 的非幂等路径上）。
func TestExecutorExecutionIDReachesContainerSpec(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{id: "sess-1", result: backend.Result{OK: true, Stdout: "done"}}
	var invExecID string
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(_ context.Context, inv externalharness.Invocation) (containerbackend.SessionSpec, error) {
			invExecID = inv.ExecutionID
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ex, err := externalharness.New(&e2eAdapter{}, externalharness.WithRunner(runner))
	if err != nil {
		t.Fatal(err)
	}
	ref := delegate.ExecutionRef{Execution: "exec-1", Attempt: 1, Token: "tok-1"}
	req := delegate.Request{Goal: "跑一下"}

	receipt, result, err := ex.Start(context.Background(), ref, req)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if receipt.Status != delegate.StatusCompleted || result.Lifecycle != delegate.LifecycleCompleted {
		t.Fatalf("执行结果不对: %+v / %+v", receipt, result)
	}
	if invExecID != "exec-1" {
		t.Fatalf("Invocation.ExecutionID = %q，want %q（身份没从 ExecutionRef 透传）", invExecID, "exec-1")
	}
	be.mu.Lock()
	spec := be.created
	be.mu.Unlock()
	if spec.ExecutionID == "" {
		t.Fatalf("SessionSpec.ExecutionID 为空（容器幂等链路断路）: %+v", spec)
	}
	if !strings.HasPrefix(spec.ExecutionID, "harness-") {
		t.Fatalf("SessionSpec.ExecutionID 不是派生的稳定标签: %q", spec.ExecutionID)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("派生的 ExecutionID 不是合法标签: %v", err)
	}
	first := spec.ExecutionID
	call, ok := be.session.call()
	if !ok {
		t.Fatal("没有调用 Exec")
	}
	if call.CallID != "exec-1" {
		t.Fatalf("SessionCall.CallID = %q，want %q（对账锚恒空）", call.CallID, "exec-1")
	}

	// 同一执行身份重跑 ⇒ 幂等键必须稳定（对账先于创建的前提）
	if _, _, err := ex.Start(context.Background(), ref, req); err != nil {
		t.Fatalf("第二次 Start: %v", err)
	}
	be.mu.Lock()
	again := be.created.ExecutionID
	be.mu.Unlock()
	if again != first {
		t.Fatalf("同一执行身份派生了不同的幂等键: %q != %q", again, first)
	}

	// 不同执行身份 ⇒ 不同幂等键（否则两件事会归并成一件）
	other := delegate.ExecutionRef{Execution: "exec-2", Attempt: 1, Token: "tok-1"}
	if _, _, err := ex.Start(context.Background(), other, req); err != nil {
		t.Fatalf("第三次 Start: %v", err)
	}
	be.mu.Lock()
	diff := be.created.ExecutionID
	be.mu.Unlock()
	if diff == first {
		t.Fatalf("不同执行身份派生了相同的幂等键: %q", diff)
	}
}

func TestRunnerDestroyFailureVisible(t *testing.T) {
	be := &fakeBackend{}
	be.session = &fakeSession{id: "sess-1", result: backend.Result{OK: true}, destroyErr: errors.New("destroy failed")}
	var destroyErr error
	runner, err := container.New(container.Config{
		Backend: be,
		Spec: func(context.Context, externalharness.Invocation) (containerbackend.SessionSpec, error) {
			return containerbackend.SessionSpec{Image: "img"}, nil
		},
		OnDestroyError: func(err error) { destroyErr = err },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Run(context.Background(), externalharness.Invocation{ExecutionID: "exec-1", Argv: []string{"run"}}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if destroyErr == nil {
		t.Fatal("销毁失败未可见")
	}
}
