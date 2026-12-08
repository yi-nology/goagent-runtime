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
}

func (s *fakeSession) ID() string { return s.id }

func (s *fakeSession) Exec(ctx context.Context, call containerbackend.SessionCall) (backend.Result, error) {
	s.mu.Lock()
	s.execCalls = append(s.execCalls, call)
	block, result, execErr := s.block, s.result, s.execErr
	s.mu.Unlock()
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
