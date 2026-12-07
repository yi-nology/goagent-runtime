package externalharness

import (
	"context"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/yi-nology/goagent-kernel/delegate"
)

func TestCodexInvocationExec(t *testing.T) {
	codex, err := NewCodex(CodexOptions{
		Binary:     "codex",
		Sandbox:    "read-only",
		Model:      "model-x",
		SchemaPath: "/tmp/schema.json",
	})
	if err != nil {
		t.Fatal(err)
	}
	inv, err := codex.Invocation(context.Background(), delegate.Request{
		Goal: "do the task",
		Cwd:  "/work",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"codex", "exec", "--json", "--skip-git-repo-check",
		"--sandbox", "read-only", "--color", "never",
		"--cd", "/work",
		"--output-schema", "/tmp/schema.json",
		"--model", "model-x",
		"do the task",
	}
	if !slices.Equal(inv.Argv, want) {
		t.Fatalf("argv = %v\n期望 %v", inv.Argv, want)
	}
	if inv.Session != "" {
		t.Fatalf("首次执行不该带会话：%q", inv.Session)
	}
}

func TestCodexInvocationResume(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	inv, err := codex.Invocation(context.Background(), delegate.Request{
		Goal:        "continue",
		Constraints: []string{CodexSessionConstraint + "sess-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(inv.Argv, " ")
	if !strings.Contains(joined, "exec resume") || !strings.Contains(joined, "sess-1") {
		t.Fatalf("续跑 argv 不对：%v", inv.Argv)
	}
	if strings.Contains(joined, "--sandbox") || strings.Contains(joined, "--cd") {
		t.Fatalf("续跑不应重复声明会话自带的 cwd/沙箱：%v", inv.Argv)
	}
	if inv.Session != "sess-1" {
		t.Fatalf("Invocation.Session = %q，期望 sess-1", inv.Session)
	}
}

func TestCodexParseCompleted(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stdout := strings.Join([]string{
		`{"type":"thread.started","thread_id":"sess-1"}`,
		`{"type":"item.completed","item":{"type":"agent_message","text":"{\"ok\":true}"}}`,
		`{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15}}`,
	}, "\n")
	receipt, result, err := codex.Parse(Invocation{}, RunOutput{Stdout: stdout, ExitCode: 0})
	if err != nil {
		t.Fatalf("解析失败：%v", err)
	}
	if receipt.Status != delegate.StatusCompleted || receipt.Summary != `{"ok":true}` {
		t.Fatalf("回执 = %+v", receipt)
	}
	if result.Lifecycle != delegate.LifecycleCompleted ||
		result.Completeness != delegate.CompletenessFull ||
		result.Certainty != delegate.CertaintyKnown {
		t.Fatalf("结果三轴 = %+v", result)
	}
	if result.ExternalSession != "sess-1" {
		t.Fatalf("ExternalSession = %q", result.ExternalSession)
	}
	if !result.UsageReporting {
		t.Fatal("JSONL 带 usage 时必须标 UsageReporting=true")
	}
	u, ok := codex.Usage(Invocation{}, RunOutput{Stdout: stdout})
	if !ok || u.PromptTokens != 10 || u.CompletionTokens != 5 || u.TotalTokens != 15 {
		t.Fatalf("Usage 解析不对: %+v ok=%v", u, ok)
	}
}

func TestCodexParseFailureEvent(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stdout := `{"type":"thread.started","thread_id":"sess-2"}` + "\n" +
		`{"type":"error","message":"model exploded"}`
	receipt, result, err := codex.Parse(Invocation{}, RunOutput{Stdout: stdout, ExitCode: 0})
	if err != nil {
		t.Fatalf("error 事件应是可解析结果：%v", err)
	}
	if receipt.Status != delegate.StatusFailed || result.Lifecycle != delegate.LifecycleFailed {
		t.Fatalf("失败事件被解释成 %q / %q", receipt.Status, result.Lifecycle)
	}
	if !strings.Contains(result.Reason, "model exploded") {
		t.Fatalf("失败原因丢了：%q", result.Reason)
	}
}

func TestCodexParseNonzeroExit(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, result, err := codex.Parse(Invocation{}, RunOutput{ExitCode: 1, Stderr: "bad flag"})
	if err != nil {
		t.Fatalf("非零退出应产出失败结果而不是解析错误：%v", err)
	}
	if result.Lifecycle != delegate.LifecycleFailed || !strings.Contains(result.Reason, "bad flag") {
		t.Fatalf("非零退出结果 = %+v", result)
	}
}

func TestCodexParseNoMessage(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := codex.Parse(Invocation{}, RunOutput{
		Stdout:   `{"type":"turn.completed"}`,
		ExitCode: 0,
	}); err == nil {
		t.Fatal("没有 agent_message 必须报错")
	}
}

func TestCodexParseSchemaInvalid(t *testing.T) {
	codex, err := NewCodex(CodexOptions{SchemaPath: "/tmp/schema.json"})
	if err != nil {
		t.Fatal(err)
	}
	stdout := `{"type":"item.completed","item":{"type":"agent_message","text":"not json"}}`
	if _, _, err := codex.Parse(Invocation{}, RunOutput{Stdout: stdout, ExitCode: 0}); err == nil {
		t.Fatal("声明了 output-schema 却返回非 JSON，必须拒收")
	}
}

func TestCodexVersionParse(t *testing.T) {
	version, err := parseCodexVersion("codex-cli 0.174.0\n")
	if err != nil || version != "0.174.0" {
		t.Fatalf("版本 = %q / %v", version, err)
	}
	if _, err := parseCodexVersion(""); err == nil {
		t.Fatal("空版本输出必须报错")
	}
	if _, err := parseCodexVersion("not-a-version"); err == nil {
		t.Fatal("不可解析的版本输出必须报错")
	}
}

// TestCodexHealthRealBinary 用本机真实 codex 做健康探测（不发起模型调用）。
// 未安装 codex 的环境显式跳过——这是环境依赖入口的显式跳过，不是伪造结果。
func TestCodexHealthRealBinary(t *testing.T) {
	if _, err := exec.LookPath("codex"); err != nil {
		t.Skip("codex 未安装：真实二进制健康探测跳过（环境依赖）")
	}
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := codex.Health(context.Background()); err != nil {
		t.Fatalf("真实 codex 健康检查失败：%v", err)
	}
	version, err := codex.Version(context.Background())
	if err != nil || strings.TrimSpace(version) == "" {
		t.Fatalf("真实 codex 版本探测失败：%q / %v", version, err)
	}
}
