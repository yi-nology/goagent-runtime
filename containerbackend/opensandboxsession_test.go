// opensandboxsession_test.go —— OpenSandbox 会话驻留面的回归面（issue #66）：
// 原生沙箱会话的生命周期 happy path、ExecutionID 对账（复用机制）、TTL
// （服务端 timeout 字段）与 Destroy 幂等，全部钉在假服务上。

package containerbackend

import (
	"context"
	"strings"
	"testing"
	"time"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// TestOpenSandboxSessionHappyPath 金线：Create（沙箱 + 端点解析 + 就绪探测）
// → Exec（同一沙箱逐条命令）→ Destroy（销毁幂等）。
func TestOpenSandboxSessionHappyPath(t *testing.T) {
	f := &fakeOSB{sseDefault: sseOK("hi\n", "warn\n")}
	o, _ := newFakeOSB(t, f,
		WithOpenSandboxAPIKey("k-123"),
		WithOpenSandboxMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}),
	)
	sb, ok := any(o).(SessionBackend)
	if !ok {
		t.Fatal("OpenSandbox 必须实现会话驻留面（SessionBackend）")
	}

	s, err := sb.Create(context.Background(), SessionSpec{
		Image:       "img@sha256:abc",
		Env:         []string{"A=1"},
		Mounts:      []backend.Mount{{Source: "/src/data", Target: "/data", ReadOnly: true}},
		WorkDir:     "/w",
		Budget:      sandbox.Budget{MaxMemory: 1 << 20},
		ExecutionID: "run-1",
	})
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	if s.ID() != "sb-1" {
		t.Fatalf("会话标识不符：%s", s.ID())
	}

	res, err := s.Exec(context.Background(), SessionCall{
		CallID:  "call-1",
		Args:    []string{"echo", "hi"},
		Env:     []string{"B=2"},
		WorkDir: "/x",
	})
	if err != nil {
		t.Fatalf("Exec 失败：%v", err)
	}
	if !res.OK || res.ExitCode != 0 || res.Stdout != "hi\n" || res.Stderr != "warn\n" {
		t.Fatalf("结果不符：%+v", res)
	}
	detail := res.Detail.(map[string]any)
	if detail["call_id"] != "call-1" || detail["session_kind"] != "sandbox" || detail["session_id"] != "sb-1" {
		t.Fatalf("Detail 缺会话面标识（公共表 session_id/session_kind）：%+v", detail)
	}

	// 创建/执行请求形状（锁内断言，断言完即放锁——Destroy 要过假服务的锁）。
	creates := f.snapshotCreates()
	if len(creates) != 1 {
		t.Fatalf("创建次数 %d", len(creates))
	}
	cb := creates[0]
	if cb.Image.URI != "img@sha256:abc" {
		t.Fatalf("digest 必须原样携带：%q", cb.Image.URI)
	}
	if len(cb.EntryPoint) != 3 || cb.EntryPoint[0] != "tail" {
		t.Fatalf("入口进程必须是保活形态：%v", cb.EntryPoint)
	}
	if cb.Metadata["execution-id"] != "run-1" {
		t.Fatalf("execution-id metadata 缺失（对账认人点）：%v", cb.Metadata)
	}
	if cb.Env["A"] != "1" || cb.ResourceLimits["memory"] != "1048576" {
		t.Fatalf("env/limits 映射不符：%+v / %+v", cb.Env, cb.ResourceLimits)
	}
	if len(cb.Volumes) != 1 || cb.Volumes[0].Host.Path != "/src/data" {
		t.Fatalf("挂载映射不符：%+v", cb.Volumes)
	}
	f.mu.Lock()
	argvs, envs := append([][]string(nil), f.commandArgvs...), append([]map[string]string(nil), f.commandEnvs...)
	f.mu.Unlock()
	if len(argvs) != 1 || argvs[0][0] != "echo" || envs[0]["B"] != "2" {
		t.Fatalf("argv/env 映射不符：%v / %v", argvs, envs)
	}
	// Destroy 幂等：第二次不再触服务。
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 失败：%v", err)
	}
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 必须幂等：%v", err)
	}
	if got := f.snapshotDeletes(); len(got) != 1 || got[0] != "sb-1" {
		t.Fatalf("销毁次数 %d（幂等 Destroy 不得再删）：%v", len(got), got)
	}
	if _, err := s.Exec(context.Background(), SessionCall{Args: []string{"true"}}); !kerrors.Is(err, ErrSessionClosed) {
		t.Fatalf("销毁后的 Exec 必须报 ErrSessionClosed，得到 %v", err)
	}
}

// TestOpenSandboxSessionExecutionID 幂等对账复用现有机制（ensureSandbox 同一条路）。
func TestOpenSandboxSessionExecutionID(t *testing.T) {
	t.Run("活沙箱命中：复用，不发创建", func(t *testing.T) {
		f := &fakeOSB{
			listItems:  []osbSandboxRef{{ID: "sb-live", Status: osbSandboxStatus{State: "Running"}}},
			sseDefault: sseOK("", ""),
		}
		o, _ := newFakeOSB(t, f)
		s, err := o.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "exec-1"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if s.ID() != "sb-live" {
			t.Fatalf("应复用既有沙箱：%s", s.ID())
		}
		if len(f.snapshotCreates()) != 0 {
			t.Fatal("对账命中不得再创建")
		}
	})

	t.Run("终态沙箱不算命中：照常创建", func(t *testing.T) {
		f := &fakeOSB{
			listItems:  []osbSandboxRef{{ID: "sb-dead", Status: osbSandboxStatus{State: "Terminated"}}},
			sseDefault: sseOK("", ""),
		}
		o, _ := newFakeOSB(t, f)
		if _, err := o.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "exec-1"}); err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if len(f.snapshotCreates()) != 1 {
			t.Fatal("终态沙箱不得被复用")
		}
	})

	t.Run("对账查询失败：fail-closed 拒绝创建", func(t *testing.T) {
		f := &fakeOSB{listStatus: 500, sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f)
		_, err := o.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "exec-1"})
		if err == nil || !strings.Contains(err.Error(), "对账查询失败") {
			t.Fatalf("对账失败必须拒绝创建：%v", err)
		}
		if len(f.snapshotCreates()) != 0 {
			t.Fatal("对账不了就不许创建")
		}
	})
}

// TestOpenSandboxSessionTTL TTL 沿用 OpenSandbox 原形（服务端 timeout 字段）：
// 装配值即会话 TTL，下限钳形。
func TestOpenSandboxSessionTTL(t *testing.T) {
	t.Run("缺省 TTL 3600", func(t *testing.T) {
		f := &fakeOSB{sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f)
		if _, err := o.Create(context.Background(), SessionSpec{Image: "img"}); err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if got := f.snapshotCreates()[0].Timeout; got != 3600 {
			t.Fatalf("缺省 TTL 应为 3600：%d", got)
		}
	})

	t.Run("装配值低于下限抬到 60（WithOpenSandboxTimeout 复用）", func(t *testing.T) {
		f := &fakeOSB{sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f, WithOpenSandboxTimeout(30))
		if _, err := o.Create(context.Background(), SessionSpec{Image: "img"}); err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if got := f.snapshotCreates()[0].Timeout; got != 60 {
			t.Fatalf("TTL 下限钳形未兑现：%d", got)
		}
	})
}

// TestOpenSandboxSessionBudget 逐调用墙钟：服务端 CommandTimeout 与客户端
// 收场两路都落 Result{OK=false, budget_exceeded}，且不动会话（沙箱存活）。
func TestOpenSandboxSessionBudget(t *testing.T) {
	t.Run("服务端 CommandTimeout：预算收场", func(t *testing.T) {
		f := &fakeOSB{sseDefault: sseFail(-1, "CommandTimeout", "deadline exceeded")}
		o, _ := newFakeOSB(t, f)
		s, err := o.Create(context.Background(), SessionSpec{Image: "img"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		res, err := s.Exec(context.Background(), SessionCall{
			Args:   []string{"run"},
			Budget: sandbox.Budget{WallClock: time.Second},
		})
		if err != nil {
			t.Fatalf("预算收场是调用失败不是基础设施故障：%v", err)
		}
		if res.OK || res.Detail.(map[string]any)["budget_exceeded"] != "wall_clock" {
			t.Fatalf("Detail 应记预算收场：%+v", res)
		}
		if err := s.Destroy(context.Background()); err != nil {
			t.Fatalf("预算收场不得销毁会话（Destroy 失败：%v）", err)
		}
	})

	t.Run("客户端墙钟：流挂起时收场", func(t *testing.T) {
		f := &fakeOSB{hangCommand: true}
		o, _ := newFakeOSB(t, f)
		s, err := o.Create(context.Background(), SessionSpec{Image: "img"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		res, err := s.Exec(context.Background(), SessionCall{
			Args:   []string{"run"},
			Budget: sandbox.Budget{WallClock: 100 * time.Millisecond},
		})
		if err != nil {
			t.Fatalf("墙钟收场是调用失败不是基础设施故障：%v", err)
		}
		if res.OK || res.Detail.(map[string]any)["budget_exceeded"] != "wall_clock" {
			t.Fatalf("墙钟收场落错：%+v", res)
		}
	})
}

// TestOpenSandboxSessionEgress 禁网校验在 Create 兑现（读回 + 探测一次到位，
// 调用不重跑探测）；校验失败销毁半截会话。
func TestOpenSandboxSessionEgress(t *testing.T) {
	t.Run("禁网装配：Create 下发全拒策略并实测探测，Exec 不重跑", func(t *testing.T) {
		f := &fakeOSB{
			sseByArgv0: map[string]string{"probe": sseOK("", "")},
			sseDefault: sseOK("done\n", ""),
		}
		o, _ := newFakeOSB(t, f,
			WithOpenSandboxEgressDeny(true),
			WithOpenSandboxEgressProbe([]string{"probe"}),
		)
		s, err := o.Create(context.Background(), SessionSpec{Image: "img"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		f.mu.Lock()
		probeRuns := len(f.commandArgvs)
		f.mu.Unlock()
		if probeRuns != 1 {
			t.Fatalf("探测应在 Create 跑一次（跑了 %d 次）", probeRuns)
		}
		if _, err := s.Exec(context.Background(), SessionCall{Args: []string{"run"}}); err != nil {
			t.Fatalf("Exec 失败：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.commandArgvs) != 2 || f.commandArgvs[1][0] != "run" {
			t.Fatalf("调用不得重跑探测：%v", f.commandArgvs)
		}
		if f.createBodies[0].NetworkPolicy == nil || f.createBodies[0].NetworkPolicy.DefaultAction != "deny" {
			t.Fatalf("禁网装配必须下发全拒策略：%+v", f.createBodies[0].NetworkPolicy)
		}
	})

	t.Run("读回形态不符：销毁半截会话并拒绝", func(t *testing.T) {
		f := &fakeOSB{policyDefault: "allow", sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f, WithOpenSandboxEgressDeny(true))
		_, err := o.Create(context.Background(), SessionSpec{Image: "img"})
		if err == nil || !kerrors.Is(err, ErrOpenSandboxEgress) {
			t.Fatalf("期望 ErrOpenSandboxEgress，得到 %v", err)
		}
		if len(f.snapshotDeletes()) != 1 {
			t.Fatalf("半截会话必须销毁（deleted=%v）", f.snapshotDeletes())
		}
	})
}

// TestOpenSandboxSessionRejections 入口闸：词表校验 / 隔离档位签字 / 挂载
// 白名单先于服务调用。
func TestOpenSandboxSessionRejections(t *testing.T) {
	f := &fakeOSB{sseDefault: sseOK("", "")}
	o, _ := newFakeOSB(t, f)
	ctx := context.Background()

	if _, err := o.Create(ctx, SessionSpec{Image: " "}); err == nil {
		t.Fatal("空镜像必须拒绝")
	}
	bad := NewOpenSandbox(WithOpenSandboxEndpoint("http://127.0.0.1:1"), WithOpenSandboxIsolation(backend.IsolationProcess))
	if _, err := bad.Create(ctx, SessionSpec{Image: "img"}); err == nil || !strings.Contains(err.Error(), "只兑现 container/vm") {
		t.Fatalf("隔离档位签字项必须校验：%v", err)
	}
	_, err := o.Create(ctx, SessionSpec{
		Image:  "img",
		Mounts: []backend.Mount{{Source: "/etc", Target: "/etc"}},
	})
	if err == nil || !kerrors.Is(err, ErrMountDenied) {
		t.Fatalf("期望 ErrMountDenied（零值策略全拒），得到 %v", err)
	}
	if len(f.snapshotCreates()) != 0 {
		t.Fatal("校验失败不得触达服务")
	}
}
