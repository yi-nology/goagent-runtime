// k8sjobsession_test.go —— K8s 会话驻留面的回归面（issue #66）：Pod 驻留的
// 生命周期 happy path、ExecutionID 对账、TTL（服务端 activeDeadlineSeconds）
// 与 Destroy 幂等，全部钉在假 apiserver 上（exec 通道走真 websocket 帧）。

package containerbackend

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// TestK8sSessionHappyPath 金线：Create（保活 Pod + 禁网策略）→ Exec（exec
// 子资源进同一 Pod）→ Destroy（Pod + 策略收场，幂等）。
func TestK8sSessionHappyPath(t *testing.T) {
	f := &fakeKube{
		sessExecFrames: [][]byte{chFrame(1, "hi\n"), chFrame(2, "warn\n")},
		sessExecStatus: &k8sExecStatus{Status: "Success"},
	}
	k := newFakeK8sSession(t, f)
	sb, ok := any(k).(SessionBackend)
	if !ok {
		t.Fatal("K8sJob 必须实现会话驻留面（SessionBackend）")
	}

	s, err := sb.Create(context.Background(), runSessionCreate(""))
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	if s.ID() == "" || !strings.HasPrefix(s.ID(), "gak-sess-") {
		t.Fatalf("会话标识缺失或前缀不符：%s", s.ID())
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
	if detail["call_id"] != "call-1" || detail["session_kind"] != "pod" || detail["session_id"] != s.ID() {
		t.Fatalf("Detail 缺会话面标识：%+v", detail)
	}

	// exec 查询串：argv 直进 command、container 指到会话容器。
	if snap := f.sessSnapshot(); len(snap.execQuery) == 1 {
		q := snap.execQuery[0]
		if got := q["command"]; len(got) != 2 || got[0] != "echo" || got[1] != "hi" {
			t.Fatalf("argv 映射不符：%v", got)
		}
		if q.Get("container") != k8sSessionContainerName {
			t.Fatalf("container 参数不符：%s", q.Get("container"))
		}
	} else {
		t.Fatalf("exec 调用次数 %d", len(f.sessSnapshot().execQuery))
	}

	// 创建载荷：保活 Command + 服务端 TTL + 安全约束 + 探测 init 容器。
	snap := f.sessSnapshot()
	if len(snap.podRaw) != 1 {
		t.Fatalf("创建次数 %d", len(snap.podRaw))
	}
	var pod k8sPodObject
	if err := json.Unmarshal(snap.podRaw[0], &pod); err != nil {
		t.Fatal(err)
	}
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != k8sSessionContainerName {
		t.Fatalf("会话容器缺失：%+v", pod.Spec.Containers)
	}
	if len(pod.Spec.Containers[0].Command) != 3 || pod.Spec.Containers[0].Command[0] != "tail" {
		t.Fatalf("入口必须是保活形态：%v", pod.Spec.Containers[0].Command)
	}
	if pod.Spec.ActiveDeadlineSeconds != int64(sessionTTLFor(0)) {
		t.Fatalf("服务端 TTL（activeDeadlineSeconds）未兑现：%d", pod.Spec.ActiveDeadlineSeconds)
	}
	if !pod.Spec.SecurityContext.RunAsNonRoot || pod.Spec.RestartPolicy != "Never" {
		t.Fatalf("Pod 安全约束/重启策略不符：%+v", pod.Spec)
	}
	if got := pod.Spec.Containers[0].Resources.Limits["memory"]; got != "1048576" {
		t.Fatalf("内存上限未兑现（MaxMemory 1Mi → limits.memory）：%+v", pod.Spec.Containers[0].Resources)
	}
	if pod.Spec.Containers[0].Image != testK8sImage {
		t.Fatalf("digest 被改动：%s", pod.Spec.Containers[0].Image)
	}

	// Destroy：Pod 按 UID 前置条件删 + 策略回收；幂等。
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 失败：%v", err)
	}
	if err := s.Destroy(context.Background()); err != nil {
		t.Fatalf("Destroy 必须幂等：%v", err)
	}
	snap = f.sessSnapshot()
	if len(snap.podDeletes) != 1 {
		t.Fatalf("Pod 删除次数 %d（幂等 Destroy 不得再删）", len(snap.podDeletes))
	}
	var opts k8sDeleteOptions
	if err := json.Unmarshal(snap.podDeletes[0].body, &opts); err != nil {
		t.Fatal(err)
	}
	if opts.Preconditions == nil || opts.Preconditions.UID == "" {
		t.Fatalf("删除必须带 UID 前置条件（issue #276 纪律）：%s", snap.podDeletes[0].body)
	}
	if _, err := s.Exec(context.Background(), SessionCall{Args: []string{"true"}}); !kerrors.Is(err, ErrSessionClosed) {
		t.Fatalf("销毁后的 Exec 必须报 ErrSessionClosed，得到 %v", err)
	}
}

// TestK8sSessionExecutionID 幂等对账复用现有机制：稳定 Pod 名 + 标签核对。
func TestK8sSessionExecutionID(t *testing.T) {
	name := sessionStableName("run-7")
	if name != sessionStableName("run-7") {
		t.Fatal("同标识必须派生同名（幂等键的绑定点）")
	}
	if name == k8sStableJobName("run-7") {
		t.Fatal("会话名与一步式 Job 名必须前缀区分（对账互不误伤）")
	}

	t.Run("活 Pod 命中：复用，不发创建", func(t *testing.T) {
		f := &fakeKube{}
		f.seedSessionPod(name, map[string]string{executionIDLabel: "run-7"}, "Running")
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate("run-7"))
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		if s.ID() != name {
			t.Fatalf("应复用既有 Pod：%s", s.ID())
		}
		if len(f.sessSnapshot().podRaw) != 0 {
			t.Fatal("对账命中不得再创建")
		}
	})

	t.Run("终态 Pod：属主核验后清理重建", func(t *testing.T) {
		f := &fakeKube{}
		f.seedSessionPod(name, map[string]string{executionIDLabel: "run-7"}, "Failed")
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate("run-7"))
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		snap := f.sessSnapshot()
		if len(snap.podRaw) != 1 {
			t.Fatal("终态 Pod 必须清理重建（会话要的是活环境）")
		}
		if len(snap.podDeletes) != 1 || snap.podDeletes[0].name != name {
			t.Fatalf("垂死 Pod 未清走：%+v", snap.podDeletes)
		}
		if s.ID() != name { // 同名重建（UID 已换新）
			t.Fatalf("重建后会话仍是该名字（同名新 UID）：%s", s.ID())
		}
	})

	t.Run("标签不符：拒绝，绝不动别人的 Pod", func(t *testing.T) {
		f := &fakeKube{}
		f.seedSessionPod(name, map[string]string{executionIDLabel: "someone-else"}, "Running")
		k := newFakeK8sSession(t, f)
		_, err := k.Create(context.Background(), runSessionCreate("run-7"))
		if err == nil || !strings.Contains(err.Error(), "执行标识不符") {
			t.Fatalf("期望标识不符拒绝：%v", err)
		}
		if len(f.sessSnapshot().podDeletes) != 0 {
			t.Fatal("别人的 Pod 不许动")
		}
	})

	t.Run("对账查询失败：fail-closed 拒绝创建", func(t *testing.T) {
		// apiserver 不可达 ⇒ 无法确认同标识 Pod 是否已存在 ⇒ 拒绝创建
		// （无挂载声明：先让请求走到对账这一步，不被零值挂载策略拦在入口）。
		dead := NewK8sJob(WithK8sEndpoint("http://127.0.0.1:1"), WithK8sNamespace(testK8sNamespace))
		_, err := dead.Create(context.Background(), SessionSpec{Image: testK8sImage, ExecutionID: "run-7"})
		if err == nil || !strings.Contains(err.Error(), "对账查询失败") {
			t.Fatalf("对账失败必须拒绝创建：%v", err)
		}
	})
}

// TestK8sSessionTTL TTL 沿用 OpenSandbox 形状：下限钳形 + 服务端兑现
// （activeDeadlineSeconds）+ TTL 到点后的调用按基础设施故障分流。
func TestK8sSessionTTL(t *testing.T) {
	t.Run("装配值抬到下限（30s → activeDeadlineSeconds=60）", func(t *testing.T) {
		f := &fakeKube{}
		k := newFakeK8sSession(t, f, WithK8sSessionTTLSeconds(30))
		if _, err := k.Create(context.Background(), runSessionCreate("")); err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		var pod k8sPodObject
		if err := json.Unmarshal(f.sessSnapshot().podRaw[0], &pod); err != nil {
			t.Fatal(err)
		}
		if pod.Spec.ActiveDeadlineSeconds != 60 {
			t.Fatalf("TTL 下限钳形未兑现：%d", pod.Spec.ActiveDeadlineSeconds)
		}
	})

	t.Run("TTL 到点（服务端强杀）后的调用 = 基础设施故障，宿主重建会话", func(t *testing.T) {
		f := &fakeKube{}
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate(""))
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		// 模拟 kubelet 到点强杀：Pod 从名册消失。
		f.mu.Lock()
		delete(f.sessionPods, s.ID())
		f.mu.Unlock()
		_, err = s.Exec(context.Background(), SessionCall{Args: []string{"true"}})
		if err == nil || !kerrors.Is(err, ErrAPICall) {
			t.Fatalf("会话没了必须按基础设施故障分流（宿主重建会话），得到 %v", err)
		}
	})
}

// TestK8sSessionBudget 逐调用墙钟与退出码判据：Success / NonZeroExitCode /
// API 错误通道三路各钉一面。
func TestK8sSessionBudget(t *testing.T) {
	t.Run("NonZeroExitCode：退出码从 message 解析（kubectl 同款）", func(t *testing.T) {
		f := &fakeKube{
			sessExecStatus: &k8sExecStatus{Status: "Failure", Reason: "NonZeroExitCode",
				Message: "command terminated with exit code 7"},
		}
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate(""))
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		res, err := s.Exec(context.Background(), SessionCall{Args: []string{"false"}})
		if err != nil {
			t.Fatalf("非零退出是调用失败不是基础设施故障：%v", err)
		}
		if res.OK || res.ExitCode != 7 {
			t.Fatalf("退出码判据不符：%+v", res)
		}
	})

	t.Run("客户端墙钟：通道挂起时收场（budget_exceeded）", func(t *testing.T) {
		f := &fakeKube{sessExecFrames: [][]byte{chFrame(1, "partial")}, sessExecHang: true}
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate(""))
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
		if !strings.Contains(res.Stdout, "partial") {
			t.Fatalf("已收到的输出应原样带回：%q", res.Stdout)
		}
	})

	t.Run("API 错误通道：Failure Status 归 stderr，不谎报成功", func(t *testing.T) {
		f := &fakeKube{
			sessExecFrames: [][]byte{chFrame(3, "api exploded")},
			sessExecStatus: &k8sExecStatus{Status: "Failure", Reason: "InternalError", Message: "api exploded"},
		}
		k := newFakeK8sSession(t, f)
		s, err := k.Create(context.Background(), runSessionCreate(""))
		if err != nil {
			t.Fatalf("Create 失败：%v", err)
		}
		res, err := s.Exec(context.Background(), SessionCall{Args: []string{"run"}})
		if err != nil {
			t.Fatalf("Failure 是调用失败不是基础设施故障：%v", err)
		}
		if res.OK || res.ExitCode != -1 || !strings.Contains(res.Stderr, "api exploded") {
			t.Fatalf("Failure 判据不符：%+v", res)
		}
	})
}

// TestK8sSessionRejections 入口闸与就绪等待失败：创建失败不留半截会话。
func TestK8sSessionRejections(t *testing.T) {
	f := &fakeKube{}
	k := newFakeK8sSession(t, f)
	if _, err := k.Create(context.Background(), SessionSpec{Image: " "}); err == nil {
		t.Fatal("空镜像必须拒绝")
	}
	spec := runSessionCreate("")
	spec.Mounts = []backend.Mount{{Source: "/etc", Target: "/etc"}}
	if _, err := k.Create(context.Background(), spec); err == nil || !kerrors.Is(err, ErrMountDenied) {
		t.Fatalf("期望 ErrMountDenied（零值策略全拒），得到 %v", err)
	}

	t.Run("Pod 未就绪即终结：清理本次创建（Pod + 策略）并拒绝", func(t *testing.T) {
		f := &fakeKube{sessPodPhase: "Failed"} // 落库即 Failed（镜像被约束拒绝的形态）
		k := newFakeK8sSession(t, f)
		_, err := k.Create(context.Background(), runSessionCreate(""))
		if err == nil || !strings.Contains(err.Error(), "未就绪即终结") {
			t.Fatalf("就绪等待失败必须上抛：%v", err)
		}
		snap := f.sessSnapshot()
		if len(snap.podDeletes) != 1 {
			t.Fatalf("半截会话必须清理（podDeletes=%+v）", snap.podDeletes)
		}
		if snap := f.snapshot(); len(snap.npDeletes) != 1 {
			t.Fatalf("半截会话的禁网策略必须回收（npDeletes=%+v）", snap.npDeletes)
		}
	})
}

// TestK8sSessionCallValidation 调用级词表：空 argv / MaxMemory 拒绝。
func TestK8sSessionCallValidation(t *testing.T) {
	f := &fakeKube{}
	k := newFakeK8sSession(t, f)
	s, err := k.Create(context.Background(), runSessionCreate(""))
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	if _, err := s.Exec(context.Background(), SessionCall{}); err == nil || !strings.Contains(err.Error(), "argv") {
		t.Fatalf("空 argv 必须响亮拒绝：%v", err)
	}
	if _, err := s.Exec(context.Background(), SessionCall{
		Args:   []string{"true"},
		Budget: sandbox.Budget{MaxMemory: 1},
	}); err == nil || !strings.Contains(err.Error(), "MaxMemory") {
		t.Fatalf("调用级 MaxMemory 必须响亮拒绝：%v", err)
	}
	if snap := f.sessSnapshot(); len(snap.execQuery) != 0 {
		t.Fatal("校验失败不得触达 exec 通道")
	}
}
