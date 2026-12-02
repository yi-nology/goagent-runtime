// dockersession_test.go —— Docker 会话驻留面的回归面（issue #66）：生命周期
// happy path、ExecutionID 对账、TTL 兜底与 Destroy 幂等，全部钉在假引擎上。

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

// TestDockerSessionHappyPath 金线：Create（保活容器）→ Exec（exec 复用容器）
// → Destroy（收场幂等），逐步钉请求形状。
func TestDockerSessionHappyPath(t *testing.T) {
	f := &fakeDockerHost{
		frames:   [][]byte{frame(1, "hello\n"), frame(2, "warn\n")},
		exitCode: 0,
	}
	d := newFakeDockerSession(t, f)
	sb, ok := any(d).(SessionBackend)
	if !ok {
		t.Fatal("Docker 必须实现会话驻留面（SessionBackend）")
	}

	s, err := sb.Create(context.Background(), SessionSpec{
		Image:       "registry.example/app@sha256:beef",
		Env:         []string{"A=1"},
		Mounts:      []backend.Mount{{Source: "/src/data", Target: "/data", ReadOnly: true}},
		WorkDir:     "/w",
		Budget:      sandbox.Budget{MaxMemory: 1 << 20},
		ExecutionID: "run-1",
	})
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	if s.ID() == "" {
		t.Fatal("会话标识缺失")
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
	if !res.OK || res.ExitCode != 0 || res.Stdout != "hello\n" || res.Stderr != "warn\n" {
		t.Fatalf("结果不符：%+v", res)
	}
	detail := res.Detail.(map[string]any)
	if detail["call_id"] != "call-1" || detail["session_kind"] != "container" {
		t.Fatalf("Detail 缺调用与会话标识：%+v", detail)
	}
	if detail["session_id"] != s.ID() {
		t.Fatalf("Detail 的会话标识与句柄不符：%+v vs %s", detail, s.ID())
	}

	snap := f.snapshot()
	if len(snap.createBodies) != 1 {
		t.Fatalf("创建次数 %d", len(snap.createBodies))
	}
	body := snap.createBodies[0]
	if body.Image != "registry.example/app@sha256:beef" {
		t.Fatalf("digest 被改动：%s", body.Image)
	}
	if len(body.Entrypoint) != 3 || body.Entrypoint[0] != "tail" {
		t.Fatalf("入口进程必须是保活形态：%v", body.Entrypoint)
	}
	if body.Labels[executionIDLabel] != "run-1" {
		t.Fatalf("execution-id 标签缺失（对账认人点）：%v", body.Labels)
	}
	if body.HostConfig.NetworkMode != dockerNetworkModeNone {
		t.Fatalf("驻留容器也必须断网（Egress 自报的兑现点）：%s", body.HostConfig.NetworkMode)
	}
	if body.HostConfig.Memory != 1<<20 {
		t.Fatalf("内存上限未兑现：%d", body.HostConfig.Memory)
	}
	if len(body.HostConfig.Binds) != 1 || !strings.HasSuffix(body.HostConfig.Binds[0], ":ro") {
		t.Fatalf("挂载声明丢失：%v", body.HostConfig.Binds)
	}
	if len(snap.started) != 1 {
		t.Fatalf("保活容器未启动：%v", snap.started)
	}
	if len(snap.execCreates) != 1 {
		t.Fatalf("exec 创建次数 %d", len(snap.execCreates))
	}
	ec := snap.execCreates[0]
	if len(ec.Cmd) != 2 || ec.Cmd[0] != "echo" || ec.Env[0] != "B=2" || ec.WorkingDir != "/x" {
		t.Fatalf("exec 请求形状不符：%+v", ec)
	}
	if !ec.AttachStdout || !ec.AttachStderr {
		t.Fatalf("exec 未挂两路输出：%+v", ec)
	}

	// Destroy：幂等——第二次 Destroy 不触引擎。
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 失败：%v", err)
	}
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 必须幂等：%v", err)
	}
	snap = f.snapshot()
	if len(snap.removed) != 1 {
		t.Fatalf("收场次数 %d（幂等 Destroy 不得再删）：%v", len(snap.removed), snap.removed)
	}
	if _, err := s.Exec(context.Background(), SessionCall{Args: []string{"true"}}); !kerrors.Is(err, ErrSessionClosed) {
		t.Fatalf("销毁后的 Exec 必须报 ErrSessionClosed，得到 %v", err)
	}
}

// TestDockerSessionExecutionID 幂等对账复用现有机制：确定性派生名 + 标签
// 核对；活容器命中即复用，终态清理重建，别人的容器绝不动。
func TestDockerSessionExecutionID(t *testing.T) {
	name := sessionContainerName("run-9")
	if name != sessionContainerName("run-9") {
		t.Fatal("同标识必须派生同名（幂等键的绑定点）")
	}

	t.Run("活容器命中：复用，不发创建", func(t *testing.T) {
		f := &fakeDockerHost{}
		f.seedContainer(name, true, map[string]string{executionIDLabel: "run-9"})
		d := newFakeDockerSession(t, f)
		s, err := d.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "run-9"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if s.ID() != name {
			t.Fatalf("应复用既有容器（按名寻址）：%s", s.ID())
		}
		if len(f.snapshot().createBodies) != 0 {
			t.Fatal("对账命中不得再创建")
		}
	})

	t.Run("终态容器：属主核验后清理重建", func(t *testing.T) {
		f := &fakeDockerHost{}
		f.seedContainer(name, false, map[string]string{executionIDLabel: "run-9"})
		d := newFakeDockerSession(t, f)
		s, err := d.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "run-9"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		snap := f.snapshot()
		if len(snap.createBodies) != 1 {
			t.Fatal("终态容器必须清理重建（会话要的是活环境）")
		}
		if len(snap.removed) != 1 || snap.removed[0] != "seeded-"+name {
			t.Fatalf("垂死对象未清走：%v", snap.removed)
		}
		if s.ID() == name {
			t.Fatal("重建后的会话应是新容器（引擎分配新 ID）")
		}
	})

	t.Run("标签不符：拒绝，绝不动别人的容器", func(t *testing.T) {
		f := &fakeDockerHost{}
		f.seedContainer(name, true, map[string]string{executionIDLabel: "someone-else"})
		d := newFakeDockerSession(t, f)
		_, err := d.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "run-9"})
		if err == nil || !strings.Contains(err.Error(), "执行标识不符") {
			t.Fatalf("期望标识不符拒绝：%v", err)
		}
		if len(f.snapshot().removed) != 0 {
			t.Fatal("别人的容器不许动")
		}
	})

	t.Run("对账查询失败：fail-closed 拒绝创建", func(t *testing.T) {
		// 引擎不可达 ⇒ 无法确认同标识容器是否已存在 ⇒ 拒绝创建（不冒险双份）。
		dead := NewDocker(WithEndpoint("http://127.0.0.1:1"))
		_, err := dead.Create(context.Background(), SessionSpec{Image: "img", ExecutionID: "run-9"})
		if err == nil || !strings.Contains(err.Error(), "对账查询失败") {
			t.Fatalf("对账失败必须拒绝创建：%v", err)
		}
	})
}

// TestDockerSessionTTL TTL 兜底（沿用 OpenSandbox TTL 形状）：下限钳形 +
// reaper 到点收场 + 显式 Destroy 解除。
func TestDockerSessionTTL(t *testing.T) {
	t.Run("TTL 下限钳形（缺省 3600 / 低值抬到 60）", func(t *testing.T) {
		if got := sessionTTLFor(0); got != 3600 {
			t.Fatalf("未装配应取缺省 3600：%d", got)
		}
		if got := sessionTTLFor(30); got != 60 {
			t.Fatalf("低于下限应抬到 60：%d", got)
		}
	})

	t.Run("reaper 到点收场（进程内兜底，引擎无原生 TTL——边界如实声明）", func(t *testing.T) {
		// 白盒直武装 reaper：60s 下限是生产判据（sessionTTLFor 钳形另测），
		// 不为测试改语义——reaper 的机制面在这里钉死。
		f := &fakeDockerHost{}
		d := newFakeDockerSession(t, f)
		f.seedContainer("gak-sess-ttl-target", true, nil)
		s := &dockerSession{d: d, containerID: "seeded-gak-sess-ttl-target",
			ttl: 80 * time.Millisecond, kind: "container"}
		s.armTTLReaper()
		waitRemoved(t, f, "seeded-gak-sess-ttl-target")
	})

	t.Run("显式 Destroy 解除 reaper（不再兜底删除）", func(t *testing.T) {
		f := &fakeDockerHost{}
		d := newFakeDockerSession(t, f)
		f.seedContainer("gak-sess-ttl-live", true, nil)
		s := &dockerSession{d: d, containerID: "seeded-gak-sess-ttl-live",
			ttl: 150 * time.Millisecond, kind: "container"}
		s.armTTLReaper()
		if err := s.Destroy(context.Background()); err != nil {
			t.Fatalf("Destroy 失败：%v", err)
		}
		time.Sleep(300 * time.Millisecond) // 过了 TTL 点：不应有 reaper 的第二次删除
		if n := f.snapshot().deleteAttempts; n != 1 {
			t.Fatalf("Destroy 后 reaper 不应再删（deleteAttempts=%d）", n)
		}
	})

	t.Run("Create 按 TTL 选项解析会话 TTL（选项 → 会话句柄）", func(t *testing.T) {
		f := &fakeDockerHost{}
		d := newFakeDockerSession(t, f, WithDockerSessionTTL(90*time.Second))
		s, err := d.Create(context.Background(), SessionSpec{Image: "img"})
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if got := s.(*dockerSession).ttl; got != 90*time.Second {
			t.Fatalf("TTL 选项未兑现到会话句柄：%s", got)
		}
	})
}

// TestDockerSessionBudget 逐调用墙钟：客户端收场，预算是调用失败不是引擎故障。
func TestDockerSessionBudget(t *testing.T) {
	f := &fakeDockerHost{hang: true}
	d := newFakeDockerSession(t, f)
	s, err := d.Create(context.Background(), SessionSpec{Image: "img"})
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	res, err := s.Exec(context.Background(), SessionCall{
		Args:   []string{"sleep", "100"},
		Budget: sandbox.Budget{WallClock: 60 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("预算收场是调用失败不是基础设施故障：%v", err)
	}
	if res.OK || res.Detail.(map[string]any)["budget_exceeded"] != "wall_clock" {
		t.Fatalf("墙钟收场落错：%+v", res)
	}
	if _, err := s.Exec(context.Background(), SessionCall{
		Args:   []string{"true"},
		Budget: sandbox.Budget{MaxMemory: 1 << 20},
	}); err == nil || !strings.Contains(err.Error(), "MaxMemory") {
		t.Fatalf("调用级 MaxMemory 必须响亮拒绝：%v", err)
	}
}

// TestDockerSessionRejections 入口闸：词表校验与挂载白名单先于引擎调用。
func TestDockerSessionRejections(t *testing.T) {
	f := &fakeDockerHost{}
	d := newFakeDockerSession(t, f)
	ctx := context.Background()

	if _, err := d.Create(ctx, SessionSpec{Image: " "}); err == nil {
		t.Fatal("空镜像必须拒绝")
	}
	_, err := d.Create(ctx, SessionSpec{
		Image:  "img",
		Mounts: []backend.Mount{{Source: "/etc", Target: "/etc"}},
	})
	if err == nil || !kerrors.Is(err, ErrMountDenied) {
		t.Fatalf("期望 ErrMountDenied（零值策略全拒），得到 %v", err)
	}
	if snap := f.snapshot(); len(snap.createBodies) != 0 {
		t.Fatal("校验失败不得触达引擎")
	}
}
