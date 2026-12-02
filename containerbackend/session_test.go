// session_test.go —— 会话驻留面的契约回归面（issue #66）：词表校验、TTL
// 形状、公共 Detail 面与三实现的编译期面（SessionBackend 接口锚）。

package containerbackend

import (
	"context"
	"strings"
	"testing"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// 三份参考实现都兑现可选会话驻留面（编译期锚；运行期行为在各 *_session_test.go）。
var (
	_ SessionBackend = (*Docker)(nil)
	_ SessionBackend = (*K8sJob)(nil)
	_ SessionBackend = (*OpenSandbox)(nil)
)

// TestSessionSpecValidation 会话声明词表（复用 backend.Job.Validate 的判据——
// 这里钉的是「同一张表」这个事实本身：非法形态一条不漏地被拒）。
func TestSessionSpecValidation(t *testing.T) {
	cases := []struct {
		name string
		spec SessionSpec
		want string // 非空 = 期望报错含此串
	}{
		{"空镜像拒绝", SessionSpec{Image: " "}, "没有镜像"},
		{"坏环境变量拒绝", SessionSpec{Image: "img", Env: []string{"NOEQ"}}, "K=V"},
		{"缺端点挂载拒绝", SessionSpec{Image: "img", Mounts: []backend.Mount{{Source: "/a"}}}, "缺少端点"},
		{"负预算拒绝", SessionSpec{Image: "img", Budget: sandbox.Budget{MaxMemory: -1}}, "负值"},
		{"非法执行标识拒绝", SessionSpec{Image: "img", ExecutionID: "-bad id-"}, "标签值形态"},
		{"合法声明通过", SessionSpec{
			Image: "img@sha256:aa", Env: []string{"A=1"},
			Mounts:      []backend.Mount{{Source: "/a", Target: "/b", ReadOnly: true}},
			WorkDir:     "/w",
			ExecutionID: "run.1_ok",
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("合法声明被拒：%v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("期望报错含 %q，得到 %v", tc.want, err)
			}
		})
	}
}

// TestSessionCallValidation 调用声明词表：argv 必填、调用级 MaxMemory 拒绝
// （驻留形态的调用级兜内存不存在——假装接受就是声明面说谎）。
func TestSessionCallValidation(t *testing.T) {
	cases := []struct {
		name string
		call SessionCall
		want string
	}{
		{"空 argv 拒绝", SessionCall{}, "argv"},
		{"坏环境变量拒绝", SessionCall{Args: []string{"run"}, Env: []string{"NOEQ"}}, "K=V"},
		{"负墙钟拒绝", SessionCall{Args: []string{"run"}, Budget: sandbox.Budget{WallClock: -1}}, "负值"},
		{"调用级 MaxMemory 拒绝", SessionCall{Args: []string{"run"}, Budget: sandbox.Budget{MaxMemory: 1}}, "MaxMemory"},
		{"合法调用通过", SessionCall{
			CallID: "c1", Args: []string{"bash", "-lc", "make"},
			Env: []string{"A=1"}, WorkDir: "/w",
			Budget: sandbox.Budget{WallClock: 1 << 20},
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("合法调用被拒：%v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("期望报错含 %q，得到 %v", tc.want, err)
			}
		})
	}
}

// TestSessionTTLShape TTL 形状（沿用 OpenSandbox 沙箱 TTL：缺省 3600、下限 60、
// 泄漏兜底不是预算——三个后端共用这一个函数）。
func TestSessionTTLShape(t *testing.T) {
	cases := []struct{ in, want int }{
		{0, 3600},    // 未装配 = 缺省
		{-5, 3600},   // 负值同未装配
		{30, 60},     // 低于下限抬到下限
		{60, 60},     // 下限本身
		{3600, 3600}, // 缺省值原样
		{7200, 7200}, // 更长的装配原样
	}
	for _, tc := range cases {
		if got := sessionTTLFor(tc.in); got != tc.want {
			t.Fatalf("sessionTTLFor(%d)=%d，期望 %d", tc.in, got, tc.want)
		}
	}
	if sessionDefaultTTLSeconds != openSandboxDefaultTTL || sessionMinTTLSeconds != openSandboxMinTTL {
		t.Fatal("会话 TTL 形状常量必须与 OpenSandbox 沙箱 TTL 同源（沿用，不另立一套）")
	}
}

// TestSessionDetailShape 公共 Detail 面：三实现同表（宿主按键读，不按实现猜）。
func TestSessionDetailShape(t *testing.T) {
	d := sessionDetail("pod", "sess-1", "call-9")
	if d["session_id"] != "sess-1" || d["session_kind"] != "pod" || d["call_id"] != "call-9" {
		t.Fatalf("Detail 公共面不符：%+v", d)
	}
	if _, ok := sessionDetail("pod", "sess-1", "")["call_id"]; ok {
		t.Fatal("空 CallID 不得占位 Detail（可观测面的诚实）")
	}
}

// TestAliveCtx 入口闸：取消的 context 在调用前响亮拒绝。
func TestAliveCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := aliveCtx(ctx); err == nil {
		t.Fatal("取消的 context 必须拒绝")
	}
	if err := aliveCtx(context.Background()); err != nil {
		t.Fatalf("活 context 不该被拒：%v", err)
	}
}

// TestSessionContainerNameStable Docker 会话名的确定性派生（与 K8s 同一张
// sanitize + 散列表，前缀区分形态）。
func TestSessionContainerNameStable(t *testing.T) {
	a, b := sessionStableName("run.1_ok"), sessionStableName("run.1_ok")
	if a != b {
		t.Fatalf("同标识必须同名（跨后端一张派生表）：%s vs %s", a, b)
	}
	if sessionContainerName("run.1_ok") != a {
		t.Fatalf("Docker 容器名应走同一派生表：%s vs %s", sessionContainerName("run.1_ok"), a)
	}
	if !strings.HasPrefix(a, "gak-sess-") {
		t.Fatalf("会话资源名前缀不符：%s", a)
	}
	if a == k8sStableJobName("run.1_ok") {
		t.Fatal("会话名与一步式作业名必须前缀区分（gak-sess- vs gak-job-，对账互不误伤）")
	}
	if !strings.HasPrefix(sessionContainerName(""), "gak-sess-") {
		t.Fatal("非幂等路径（空标识）的随机名必须保留会话前缀")
	}
}
