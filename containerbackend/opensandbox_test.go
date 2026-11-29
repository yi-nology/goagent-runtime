// opensandbox_test.go —— OpenSandbox 参考实现的回归面：自报、映射、
// 执行流、禁网面、执行标识对账与预算收场，全部钉在假服务上。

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

// TestOpenSandboxDeclarations 自报四条：档位签字、声明面门禁、预算能力、身份。
func TestOpenSandboxDeclarations(t *testing.T) {
	o := NewOpenSandbox()
	if o.ID() != backendOpenSandboxID {
		t.Fatalf("缺省 id 错误：%s", o.ID())
	}
	if o.Isolation() != backend.IsolationContainer {
		t.Fatal("缺省必须按弱的容器档自报")
	}
	if got := NewOpenSandbox(WithOpenSandboxIsolation(backend.IsolationVM)).Isolation(); got != backend.IsolationVM {
		t.Fatal("显式提档必须生效")
	}

	// 声明面门禁：禁网装配 + 探测装配齐备才报禁网档（fail-closed）。
	cases := []struct {
		name        string
		deny, probe bool
		want        sandbox.EgressMode
	}{
		{"未装配：unrestricted", false, false, sandbox.EgressUnrestricted},
		{"只装配禁网：按兜不住降级", true, false, sandbox.EgressUnrestricted},
		{"只装配探测：按兜不住降级", false, true, sandbox.EgressUnrestricted},
		{"两者齐备：denied", true, true, sandbox.EgressDenied},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts []OpenSandboxOption
			if tc.deny {
				opts = append(opts, WithOpenSandboxEgressDeny(true))
			}
			if tc.probe {
				opts = append(opts, WithOpenSandboxEgressProbe([]string{"probe"}))
			}
			if got := NewOpenSandbox(opts...).Egress(); got != tc.want {
				t.Fatalf("Egress()=%s，期望 %s", got, tc.want)
			}
		})
	}

	// 预算能力：内存兜得住，截断与逐调用计数兜不住——不占便宜。
	o2 := NewOpenSandbox()
	if !o2.Capable(sandbox.Budget{MaxMemory: 1}) || o2.Capable(sandbox.Budget{MaxBytes: 1}) ||
		o2.Capable(sandbox.Budget{MaxCalls: 1}) || o2.Capable(sandbox.Budget{}) {
		t.Fatal("Capable 自报与契约不符")
	}
}

// TestOpenSandboxExec 金线：创建映射 → 执行面 → 收流 → 清理，逐步钉请求形状。
func TestOpenSandboxExec(t *testing.T) {
	f := &fakeOSB{sseDefault: sseOK("hello\n", "warn\n")}
	o, _ := newFakeOSB(t, f,
		WithOpenSandboxAPIKey("k-123"),
		WithOpenSandboxMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}),
	)
	res, err := o.Exec(context.Background(), backend.Job{
		Image: "img@sha256:abc",
		Args:  []string{"echo", "hi"},
		Env:   []string{"A=1"},
		Mounts: []backend.Mount{
			{Source: "/src/data", Target: "/data", ReadOnly: true},
		},
		WorkDir: "/work",
		Budget:  sandbox.Budget{MaxMemory: 1 << 20, WallClock: 5 * time.Second},
	})
	if err != nil {
		t.Fatalf("Exec 失败：%v", err)
	}
	if !res.OK || res.ExitCode != 0 || res.Stdout != "hello\n" || res.Stderr != "warn\n" {
		t.Fatalf("结果不符：%+v", res)
	}
	if res.Detail.(map[string]any)["sandbox_id"] != "sb-1" {
		t.Fatalf("Detail 缺沙箱标识：%+v", res.Detail)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.createBodies) != 1 {
		t.Fatalf("创建次数 %d", len(f.createBodies))
	}
	cb := f.createBodies[0]
	if cb.Image.URI != "img@sha256:abc" {
		t.Fatalf("digest 必须原样携带：%q", cb.Image.URI)
	}
	if len(cb.EntryPoint) != 3 || cb.EntryPoint[0] != "tail" {
		t.Fatalf("入口进程必须是保活形态：%v", cb.EntryPoint)
	}
	if cb.Env["A"] != "1" || cb.ResourceLimits["memory"] != "1048576" {
		t.Fatalf("env/limits 映射不符：%+v / %+v", cb.Env, cb.ResourceLimits)
	}
	if cb.Timeout < 60 {
		t.Fatalf("沙箱 TTL 低于 spec 下限：%d", cb.Timeout)
	}
	if len(cb.Volumes) != 1 || cb.Volumes[0].Host.Path != "/src/data" ||
		cb.Volumes[0].MountPath != "/data" || !cb.Volumes[0].ReadOnly {
		t.Fatalf("挂载映射不符：%+v", cb.Volumes)
	}
	if cb.NetworkPolicy != nil {
		t.Fatal("未装配禁网时不得下发 networkPolicy（缺省 allow-all 是线上契约）")
	}
	if f.apiKeys[0] != "k-123" {
		t.Fatalf("鉴权头未带：%q", f.apiKeys[0])
	}
	if len(f.commandArgvs) != 1 || len(f.commandArgvs[0]) != 2 || f.commandArgvs[0][0] != "echo" {
		t.Fatalf("argv 映射不符：%v", f.commandArgvs)
	}
	if f.commandEnvs[0]["A"] != "1" {
		t.Fatalf("命令环境未透传：%v", f.commandEnvs[0])
	}
	if len(f.deleted) != 1 || f.deleted[0] != "sb-1" {
		t.Fatalf("清理义务未兑现：%v", f.deleted)
	}
}

// TestOpenSandboxEmptyArgs 空 Args 响亮拒绝：镜像缺省入口无从得知，不静默跑保活。
func TestOpenSandboxEmptyArgs(t *testing.T) {
	o, f := newFakeOSB(t, &fakeOSB{sseDefault: sseOK("", "")})
	_, err := o.Exec(context.Background(), backend.Job{Image: "img"})
	if err == nil || !strings.Contains(err.Error(), "空 Args") {
		t.Fatalf("空 Args 必须被拒绝：%v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.createBodies) != 0 {
		t.Fatal("拒绝必须先于服务调用")
	}
}

// TestOpenSandboxMountPolicy 挂载白名单：攻击形态在创建阶段拦下（issue #187 同纪律）。
func TestOpenSandboxMountPolicy(t *testing.T) {
	o, f := newFakeOSB(t, &fakeOSB{sseDefault: sseOK("", "")}) // 缺省零值策略 = 全拒
	_, err := o.Exec(context.Background(), backend.Job{
		Image:  "img",
		Args:   []string{"true"},
		Mounts: []backend.Mount{{Source: "/etc", Target: "/etc"}},
	})
	if err == nil || !kerrors.Is(err, ErrMountDenied) {
		t.Fatalf("期望 ErrMountDenied，得到 %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.createBodies) != 0 {
		t.Fatal("策略拒绝必须先于服务调用")
	}
}

// TestOpenSandboxEgress 禁网面：下发形态、读回校验、探测实测三段各钉一面。
func TestOpenSandboxEgress(t *testing.T) {
	t.Run("禁网装配：创建即下发全拒策略，探测通过放行", func(t *testing.T) {
		f := &fakeOSB{
			sseByArgv0: map[string]string{"probe": sseOK("", "")},
			sseDefault: sseOK("done\n", ""),
		}
		o, _ := newFakeOSB(t, f,
			WithOpenSandboxEgressDeny(true),
			WithOpenSandboxEgressProbe([]string{"probe"}),
		)
		res, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
		if err != nil {
			t.Fatalf("Exec 失败：%v", err)
		}
		if !res.OK || res.Detail.(map[string]any)["egress_verified"] != true {
			t.Fatalf("探测通过后应记 egress_verified：%+v", res.Detail)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.createBodies[0].NetworkPolicy == nil || f.createBodies[0].NetworkPolicy.DefaultAction != "deny" {
			t.Fatalf("禁网装配必须下发全拒策略：%+v", f.createBodies[0].NetworkPolicy)
		}
		if len(f.commandArgvs) != 2 || f.commandArgvs[0][0] != "probe" {
			t.Fatalf("探测必须先于作业：%v", f.commandArgvs)
		}
	})

	t.Run("读回形态不符：fail-closed 拒绝执行", func(t *testing.T) {
		f := &fakeOSB{policyDefault: "allow", sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f, WithOpenSandboxEgressDeny(true))
		_, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
		if err == nil || !kerrors.Is(err, ErrOpenSandboxEgress) {
			t.Fatalf("期望 ErrOpenSandboxEgress，得到 %v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.commandArgvs) != 0 {
			t.Fatal("读回不符不得放行作业")
		}
	})

	t.Run("探测未通过：fail-closed 拒绝执行", func(t *testing.T) {
		f := &fakeOSB{
			sseByArgv0: map[string]string{"probe": sseFail(1, "CommandExecError", "connected")},
			sseDefault: sseOK("", ""),
		}
		o, _ := newFakeOSB(t, f,
			WithOpenSandboxEgressDeny(true),
			WithOpenSandboxEgressProbe([]string{"probe"}),
		)
		_, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
		if err == nil || !kerrors.Is(err, ErrOpenSandboxEgress) {
			t.Fatalf("期望 ErrOpenSandboxEgress，得到 %v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.commandArgvs) != 1 {
			t.Fatal("探测未通过不得放行作业")
		}
	})
}

// TestOpenSandboxExecutionID 执行标识：对账先于创建，命中即复用；对账失败拒绝创建。
func TestOpenSandboxExecutionID(t *testing.T) {
	t.Run("对账命中：不发第二次创建，复用既有沙箱", func(t *testing.T) {
		f := &fakeOSB{
			listItems:  []osbSandboxRef{{ID: "sb-live", Status: osbSandboxStatus{State: "Running"}}},
			sseDefault: sseOK("ok\n", ""),
		}
		o, _ := newFakeOSB(t, f)
		res, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, ExecutionID: "exec-1",
		})
		if err != nil {
			t.Fatalf("Exec 失败：%v", err)
		}
		if res.Detail.(map[string]any)["sandbox_id"] != "sb-live" || res.Detail.(map[string]any)["reused"] != true {
			t.Fatalf("应复用既有沙箱：%+v", res.Detail)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createBodies) != 0 {
			t.Fatal("对账命中不得再创建")
		}
	})

	t.Run("终态沙箱不算命中：照常创建", func(t *testing.T) {
		f := &fakeOSB{
			listItems:  []osbSandboxRef{{ID: "sb-dead", Status: osbSandboxStatus{State: "Terminated"}}},
			sseDefault: sseOK("", ""),
		}
		o, _ := newFakeOSB(t, f)
		_, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, ExecutionID: "exec-1",
		})
		if err != nil {
			t.Fatalf("Exec 失败：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createBodies) != 1 {
			t.Fatal("终态沙箱不得被复用")
		}
	})

	t.Run("对账查询失败：fail-closed 拒绝创建", func(t *testing.T) {
		f := &fakeOSB{listStatus: 500, sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f)
		_, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, ExecutionID: "exec-1",
		})
		if err == nil || !strings.Contains(err.Error(), "对账查询失败") {
			t.Fatalf("对账失败必须拒绝创建：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createBodies) != 0 {
			t.Fatal("对账不了就不许创建")
		}
	})

	t.Run("创建元数据骑执行标识（对账的认人点）", func(t *testing.T) {
		f := &fakeOSB{sseDefault: sseOK("", "")}
		o, _ := newFakeOSB(t, f)
		_, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, ExecutionID: "exec-9",
		})
		if err != nil {
			t.Fatalf("Exec 失败：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		md := f.createBodies[0].Metadata
		if md["execution-id"] != "exec-9" || !strings.HasPrefix(md["name"], "gak-exec-9") {
			t.Fatalf("元数据不符：%v", md)
		}
	})
}

// TestOpenSandboxBudget 墙钟预算：服务端到点与客户端收场两路都落 Result{OK=false}。
func TestOpenSandboxBudget(t *testing.T) {
	t.Run("服务端 CommandTimeout：预算收场", func(t *testing.T) {
		f := &fakeOSB{sseDefault: sseFail(-1, "CommandTimeout", "deadline exceeded")}
		o, _ := newFakeOSB(t, f)
		res, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, Budget: sandbox.Budget{WallClock: time.Second},
		})
		if err != nil {
			t.Fatalf("预算收场是作业失败不是基础设施故障：%v", err)
		}
		if res.OK {
			t.Fatal("被预算终止必须 OK=false")
		}
		if res.Detail.(map[string]any)["budget_exceeded"] != "wall_clock" {
			t.Fatalf("Detail 应记预算收场：%+v", res.Detail)
		}
	})

	t.Run("客户端墙钟：流挂起时收场", func(t *testing.T) {
		f := &fakeOSB{hangCommand: true}
		o, _ := newFakeOSB(t, f)
		res, err := o.Exec(context.Background(), backend.Job{
			Image: "img", Args: []string{"run"}, Budget: sandbox.Budget{WallClock: 100 * time.Millisecond},
		})
		if err != nil {
			t.Fatalf("墙钟收场是作业失败不是基础设施故障：%v", err)
		}
		if res.OK || res.Detail.(map[string]any)["budget_exceeded"] != "wall_clock" {
			t.Fatalf("墙钟收场落错：%+v", res)
		}
	})
}

// TestOpenSandboxStreamNoTerminal 流断无终态：命令是否跑完不可判，响亮报错。
func TestOpenSandboxStreamNoTerminal(t *testing.T) {
	f := &fakeOSB{sseDefault: `{"type":"init","text":"cmd-1"}` + "\n\n" +
		`{"type":"stdout","text":"partial"}` + "\n\n"}
	o, _ := newFakeOSB(t, f)
	_, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
	if err == nil || !kerrors.Is(err, ErrOpenSandboxCall) {
		t.Fatalf("期望 ErrOpenSandboxCall（未见终态），得到 %v", err)
	}
}

// TestOpenSandboxStreamFraming 两种帧形态都认（与官方 SDK 同口径）：
// spec 的 data: 帧、execd 实际的 NDJSON 行，尾事件不带空行也要收口。
func TestOpenSandboxStreamFraming(t *testing.T) {
	t.Run("spec 形态（data: 帧）", func(t *testing.T) {
		res, err := osbParseCommandStream(strings.NewReader(
			"data: {\"type\":\"stdout\",\"text\":\"a\"}\n\n" +
				"data: {\"type\":\"execution_complete\",\"exit_code\":0}\n"))
		if err != nil || !res.ok || res.stdout != "a" {
			t.Fatalf("data: 帧解析不符：%+v / %v", res, err)
		}
	})
	t.Run("NDJSON 尾事件不带空行（流尾收口）", func(t *testing.T) {
		res, err := osbParseCommandStream(strings.NewReader(
			`{"type":"stdout","text":"b"}` + "\n\n" +
				`{"type":"execution_complete","exit_code":0}`))
		if err != nil || !res.ok || res.stdout != "b" {
			t.Fatalf("NDJSON 流尾收口不符：%+v / %v", res, err)
		}
	})
	t.Run("终态之后的 ping 噪声不碍判定", func(t *testing.T) {
		res, err := osbParseCommandStream(strings.NewReader(sseOK("c\n", "") +
			`{"type":"ping","text":"pong"}` + "\n\n"))
		if err != nil || !res.ok || res.stdout != "c\n" {
			t.Fatalf("ping 噪声处理不符：%+v / %v", res, err)
		}
	})
}

// TestOpenSandboxCreateGrading 创建结果分级：4xx=一定没建成；5xx/传输=不确定不清理。
func TestOpenSandboxCreateGrading(t *testing.T) {
	t.Run("4xx 拒绝", func(t *testing.T) {
		f := &fakeOSB{createStatus: 422}
		o, _ := newFakeOSB(t, f)
		_, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
		if err == nil || !kerrors.Is(err, ErrOpenSandboxCall) {
			t.Fatalf("期望 ErrOpenSandboxCall，得到 %v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.deleted) != 0 {
			t.Fatal("一定没建成的创建不得触发清理")
		}
	})

	t.Run("5xx 不确定：不清理，留给对账", func(t *testing.T) {
		f := &fakeOSB{createStatus: 503}
		o, _ := newFakeOSB(t, f)
		_, err := o.Exec(context.Background(), backend.Job{Image: "img", Args: []string{"run"}})
		if err == nil || !strings.Contains(err.Error(), "不确定") {
			t.Fatalf("5xx 必须落在「不确定」语义上：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.deleted) != 0 {
			t.Fatal("不确定的创建不得清理（可能砍掉已建成的沙箱）")
		}
	})
}

// TestOpenSandboxWireUnits 线上单位三处不同：TTL 秒、命令毫秒、预算 Duration。
func TestOpenSandboxWireUnits(t *testing.T) {
	f := &fakeOSB{sseDefault: sseOK("", "")}
	o, _ := newFakeOSB(t, f, WithOpenSandboxTimeout(30)) // 低于 spec 下限，应被抬到 60
	_, err := o.Exec(context.Background(), backend.Job{
		Image: "img", Args: []string{"run"}, Budget: sandbox.Budget{WallClock: 90 * time.Second},
	})
	if err != nil {
		t.Fatalf("Exec 失败：%v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createBodies[0].Timeout != 150 { // 墙钟 90s + 60s 兜底 > TTL 装配值
		t.Fatalf("TTL 未按墙钟抬高：%d", f.createBodies[0].Timeout)
	}
}
