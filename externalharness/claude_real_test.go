package externalharness

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// TestClaudeRealBinaryHealth 真实 Claude Code 二进制的版本/健康探测（不发模型请求）。
// 未安装 claude 的机器显式 skip——不伪造「已验证」。
//
// 纪律与 codex_real_test.go 同款：健康探测只回答「二进制在不在、版本能不能解析」，
// 不回答「能不能登录、能不能跑任务」——那是执行期事实，必须有真模型请求才谈得上，
// 而真模型请求需要宿主凭证（CI 没有 ⇒ 本仓不常跑）。
//
// 为什么只探测不写适配器：Claude Code 的**协议面**（事件流形状 / 续跑语义）尚未
// 验证。没验证就写适配器 = 纸面支持（docs/EXTERNAL-HARNESS.md §3 明确阻塞）。
// 因此本用例里的 Build/Parse 只为让 CLIAdapter 装配通过：Parse 一律报错，
// 绝不伪造「解析成功」。
func TestClaudeRealBinaryHealth(t *testing.T) {
	path, err := exec.LookPath("claude")
	if err != nil {
		t.Skip("claude 未安装：真实二进制验收跳过（不伪造已验证）。起法：npm i -g @anthropic-ai/claude-code，装好后重跑本用例")
	}
	adapter, err := NewCLI(CLIConfig{
		ID:           "claude",
		Binary:       path,
		VersionArgs:  []string{"--version"},
		ProbeEnv:     []string{"PATH", "HOME"},
		ProbeTimeout: 10 * time.Second,
		Offer:        delegate.Offer{Name: "claude"},
		// 续跑未验证 ⇒ 显式声明不支持（不许用重跑冒充续跑）。
		ResumePolicy: delegate.ResumeUnsupported,
		// 探测用最小装配：本用例不构造执行规格、不解析任何输出。
		Build: func(context.Context, delegate.Request) (Invocation, error) {
			return Invocation{}, errors.New("externalharness: Claude Code 协议未验证（探测用例不构造执行规格）")
		},
		Parse: func(Invocation, RunOutput) (delegate.Receipt, delegate.Result, error) {
			return delegate.Receipt{}, delegate.Result{}, errors.New("externalharness: Claude Code 协议未验证（探测用例不解析输出）")
		},
	})
	if err != nil {
		t.Fatalf("装配探测用 CLI Adapter 失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	version, err := adapter.Version(ctx)
	if err != nil {
		t.Fatalf("claude --version: %v", err)
	}
	if strings.TrimSpace(version) == "" {
		t.Fatal("claude 版本输出为空")
	}
	if !strings.ContainsAny(version, "0123456789") {
		t.Fatalf("claude 版本输出不含版本号: %q", version)
	}
	if err := adapter.Health(ctx); err != nil {
		t.Fatalf("claude 健康检查: %v", err)
	}
	t.Logf("claude real binary: %s (%s)", version, path)
}
