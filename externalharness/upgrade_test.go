package externalharness

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// Harness 面的滚动升级兼容用例（issue #177 §4 第 4 条，对应矩阵 UM-07）：
// CLI 事件协议解析失败必须钉死为 partial + 显式缺失项——不冒充 full。
//
// 为什么这条不能靠「解析成功就算完成」糊过去：宿主拿到 full 就当产出完整，
// 而坏行/坏协议意味着**有一段输出没读懂**。报告层把「没读懂」写成
// 「完整」，下游没有任何补救机会（kernel 的三轴判据要求 partial 必带
// Missing，full 不得带 Missing——见 delegate.Result.Validate）。

// TestCodexParseBadLineDegradesToPartial Codex JSONL 里有坏行：执行仍算
// 完成（不因一行噪声判红），但完整性降级为 partial 并列出缺失项。
func TestCodexParseBadLineDegradesToPartial(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stdout := strings.Join([]string{
		`{"type":"thread.started","thread_id":"sess-bad"}`,
		`{"type":"item.completed","item":{"type":"agent_message","text":"done"}}`,
		`{"type":"item.completed", oops`,
	}, "\n")
	receipt, result, err := codex.Parse(Invocation{}, RunOutput{Stdout: stdout, ExitCode: 0})
	if err != nil {
		t.Fatalf("坏行不该把一次执行判红: %v", err)
	}
	if receipt.Status != delegate.StatusCompleted {
		t.Fatalf("回执状态 %q，期望 completed", receipt.Status)
	}
	if result.Lifecycle != delegate.LifecycleCompleted {
		t.Fatalf("生命周期 %q，期望 completed", result.Lifecycle)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("协议解析失败不得报完整成功，得到 %q", result.Completeness)
	}
	if len(result.Missing) == 0 {
		t.Fatal("partial 的结果必须带显式缺失项")
	}
	if !strings.Contains(result.Missing[0], "无法解析") {
		t.Fatalf("缺失项没有说清缺了什么: %+v", result.Missing)
	}
}

// TestCodexParseOnlyBadLinesIsParseFailure 全是坏行：判解析失败（不是
// 「成功地什么都没产出」）。
func TestCodexParseOnlyBadLinesIsParseFailure(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := codex.Parse(Invocation{}, RunOutput{
		Stdout:   "not json\nalso not json\n",
		ExitCode: 0,
	}); err == nil {
		t.Fatal("全是坏行必须判解析失败")
	}
}

// TestCodexParseFailureThroughExecutorIsPartial Executor 侧：CLI 协议解析
// 失败合成的结果不得是 full（必须是 partial + 缺失面）。
func TestCodexParseFailureThroughExecutorIsPartial(t *testing.T) {
	codex, err := NewCodex(CodexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ex, err := New(codex, WithRunner(&staticRunner{
		out: RunOutput{Stdout: "not json\n", Stderr: "boom", ExitCode: 1},
	}))
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	receipt, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("协议解析失败应合成合法结果而不是 error: %v", err)
	}
	if receipt.Status != delegate.StatusFailed || result.Lifecycle != delegate.LifecycleFailed {
		t.Fatalf("解析失败的生命周期 %q / 回执 %q，期望 failed", result.Lifecycle, receipt.Status)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("协议解析失败不得报完整成功，得到 %q", result.Completeness)
	}
	if len(result.Missing) == 0 {
		t.Fatal("协议解析失败必须带显式缺失项")
	}
	if result.Reason == "" {
		t.Fatal("失败结果必须带原因")
	}
}

// TestUnparseableOutputIsNotFull 通用 Adapter 的输出不可解析：合成结果同样
// 不得是 full（不冒充完整成功）。
func TestUnparseableOutputIsNotFull(t *testing.T) {
	adapter := &fakeAdapter{scenario: "exit1", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second}
	ex := mustExecutor(t, adapter)

	_, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("非零退出且有 stderr 时应合成失败结果而不是 error: %v", err)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("解析失败不得报完整成功，得到 %q", result.Completeness)
	}
	if len(result.Missing) == 0 {
		t.Fatal("解析失败必须带显式缺失项")
	}
}

// staticRunner 固定回一份进程输出的假 Runner（不 spawn 真实进程）。
type staticRunner struct {
	out RunOutput
	err error
}

func (r *staticRunner) Run(context.Context, Invocation) (RunOutput, error) {
	return r.out, r.err
}
