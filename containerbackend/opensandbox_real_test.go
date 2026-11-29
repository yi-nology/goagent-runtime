// opensandbox_real_test.go —— OpenSandbox 真服务验收（线上契约的字节形态
// 没有替身可证：SSE 帧、端点应答、策略读回都以真服务为准）。
//
// 跑法（仿 k8sjob_realcluster_test.go 的门控纪律：缺环境变量显式 skip，
// 不伪造结果）：
//
//	GAK_OSB_E2E_ENDPOINT=http://127.0.0.1:8080 \
//	GAK_OSB_E2E_API_KEY=osb-test-key \
//	go test ./containerbackend/ -run '^TestOpenSandboxRealServer' -v -count=1
package containerbackend

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// newRealOSB 真服务后端（未给端点即显式 skip——真验收不允许静默降级成假绿）。
func newRealOSB(t *testing.T, opts ...OpenSandboxOption) *OpenSandbox {
	t.Helper()
	endpoint := os.Getenv("GAK_OSB_E2E_ENDPOINT")
	if endpoint == "" {
		t.Skip("未设 GAK_OSB_E2E_ENDPOINT：真服务验收需要 OpenSandbox 服务端（uvx opensandbox-server --config ...）")
	}
	return NewOpenSandbox(append([]OpenSandboxOption{
		WithOpenSandboxEndpoint(endpoint),
		WithOpenSandboxAPIKey(os.Getenv("GAK_OSB_E2E_API_KEY")),
		WithOpenSandboxReadyWait(120 * time.Second), // 首个沙箱要拉 execd 镜像
	}, opts...)...)
}

// TestOpenSandboxRealServerGolden 金线：创建 → 执行 → 收流 → 清理全走真服务，
// 顺带钉死 argv/envs/退出码三处线上形态。
func TestOpenSandboxRealServerGolden(t *testing.T) {
	o := newRealOSB(t)
	res, err := o.Exec(context.Background(), backend.Job{
		Image:  "alpine:3.20",
		Args:   []string{"sh", "-c", "echo hello-$GREETING"},
		Env:    []string{"GREETING=osb"},
		Budget: sandbox.Budget{WallClock: 60 * time.Second},
	})
	if err != nil {
		t.Fatalf("真服务金线失败：%v", err)
	}
	if !res.OK || res.ExitCode != 0 {
		t.Fatalf("期望成功：%+v", res)
	}
	if !strings.Contains(res.Stdout, "hello-osb") {
		t.Fatalf("envs/argv 线上形态不符，stdout=%q", res.Stdout)
	}
	if res.Detail.(map[string]any)["sandbox_id"] == nil {
		t.Fatalf("Detail 缺沙箱标识：%+v", res.Detail)
	}
}

// TestOpenSandboxRealServerNonZero 非零退出走 error 事件的 error.exit_code
// （spec 明言：非零不用 exit_code 字段）——真服务核对退出码不丢。
func TestOpenSandboxRealServerNonZero(t *testing.T) {
	o := newRealOSB(t)
	res, err := o.Exec(context.Background(), backend.Job{
		Image:  "alpine:3.20",
		Args:   []string{"sh", "-c", "echo out; echo boom >&2; exit 3"},
		Budget: sandbox.Budget{WallClock: 60 * time.Second},
	})
	if err != nil {
		t.Fatalf("真服务非零用例失败：%v", err)
	}
	if res.OK || res.ExitCode != 3 {
		t.Fatalf("非零退出应落 OK=false/ExitCode=3：%+v", res)
	}
	if !strings.Contains(res.Stderr, "boom") {
		t.Fatalf("stderr 未收全：%q", res.Stderr)
	}
}

// TestOpenSandboxRealServerEgress 禁网面：真服务的 networkpolicy 下发与读回
// 形态（fsb 不回报 enforcementMode——数据面证明归探测，本用例只证控制面）。
func TestOpenSandboxRealServerEgress(t *testing.T) {
	o := newRealOSB(t, WithOpenSandboxEgressDeny(true))
	res, err := o.Exec(context.Background(), backend.Job{
		Image:  "alpine:3.20",
		Args:   []string{"echo", "locked"},
		Budget: sandbox.Budget{WallClock: 60 * time.Second},
	})
	if err != nil {
		t.Fatalf("禁网装配下金线失败：%v", err)
	}
	if !res.OK || !strings.Contains(res.Stdout, "locked") {
		t.Fatalf("禁网沙箱内的本地执行应正常：%+v", res)
	}
	if res.Detail.(map[string]any)["egress_verified"] != false {
		t.Fatalf("未装配探测不得记实测通过：%+v", res.Detail)
	}
}
