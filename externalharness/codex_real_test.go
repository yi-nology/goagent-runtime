package externalharness

import (
	"context"
	"os/exec"
	"testing"
	"time"
)

// TestCodexRealBinaryHealth 真实 Codex 二进制的版本/健康探测（不发模型请求）。
// 未安装 codex 的机器显式 skip——不伪造「已验证」。
func TestCodexRealBinaryHealth(t *testing.T) {
	path, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("codex 未安装：真实二进制验收跳过（不伪造已验证）")
	}
	codex, err := NewCodex(CodexOptions{Binary: path, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("NewCodex: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	version, err := codex.Version(ctx)
	if err != nil {
		t.Fatalf("codex --version: %v", err)
	}
	if version == "" {
		t.Fatal("codex 版本输出为空")
	}
	if err := codex.Health(ctx); err != nil {
		t.Fatalf("codex 健康检查: %v", err)
	}
	t.Logf("codex real binary: %s (%s)", version, path)
}
