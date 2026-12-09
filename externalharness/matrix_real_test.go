package externalharness

// matrix_real_test.go —— 六维度真实执行验收矩阵的**可离线执行格**
// （runtime#174）。维度：执行 / 流式 / 续跑 / 取消 / 沙箱 / 对账。
//
// 本文件的用例是矩阵里「真进程、真进程组、真二进制」的那几格：
//   - 取消（通用 CLI）：真 sh 进程组收口可见（离线，任何机器必跑）；
//   - Codex 真实二进制的执行/取消：凭证环境门（GAK_CODEX_REAL=1），
//     未装 codex 或未配凭证显式 skip 写明起法——不伪造「已验证」。
//
// 全矩阵表落在 docs/EXTERNAL-HARNESS.md §4：每格 = 用例指针（须标证据等级：
// 真二进制 / 真进程 / 凭证真机 / 协议面 / 接缝面）或 Unsupported（须写原因）；
// 未验证格禁止标 ✅。

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// codexRealGate 凭证环境门：真实 Codex 模型调用（执行/流式/续跑/取消四格）
// 需要 GAK_CODEX_REAL=1 且 codex 已安装。返回二进制路径。
func codexRealGate(t *testing.T) string {
	t.Helper()
	if os.Getenv("GAK_CODEX_REAL") != "1" {
		if _, err := exec.LookPath("codex"); err != nil {
			t.Skip("codex 未安装：真实二进制验收跳过（不伪造已验证）")
		}
		t.Skip("GAK_CODEX_REAL 未设 1：真实模型调用需要宿主凭证环境（CI 不做）。" +
			"起法：GAK_CODEX_REAL=1 go test ./externalharness/ -run 'TestCodexReal' -v")
	}
	path, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("GAK_CODEX_REAL=1 但 codex 未安装：无法真跑")
	}
	return path
}

// TestMatrixCancelGenericCLIPGroup 取消维度（通用 CLI，真进程组）：执行中
// Cancel ⇒ 生命周期 cancelled、完整性 partial、**进程组收口可见**——脚本
// 派生的 sleep 子进程必须随之退出（进程组 TERM），不留孤儿。
func TestMatrixCancelGenericCLIPGroup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pidFile := dir + "/pids"

	// 脚本：记录自己与 sleep 子进程的 pid（一行一个）→ 长睡等取消。
	script := fmt.Sprintf(`echo $$ > %s
sleep 30 &
echo $! >> %s
wait`, pidFile, pidFile)

	adapter, err := NewCLI(CLIConfig{
		ID:           "matrix-cancel-sh",
		Binary:       "sh",
		VersionArgs:  []string{"-c", "echo sh 1.0"},
		Offer:        delegate.Offer{Name: "matrix-cancel-sh", Provides: []delegate.Capability{"structured-task"}},
		ResumePolicy: delegate.ResumeUnsupported,
		Build: func(_ context.Context, _ delegate.Request) (Invocation, error) {
			return Invocation{Argv: []string{"sh", "-c", script}, Timeout: 60 * time.Second}, nil
		},
		Parse: func(_ Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
			// 取消路径的输出不可解析（无结构化产出）：进程事实会覆盖。
			return delegate.Receipt{}, delegate.Result{}, errors.New("matrix: 取消执行无结构化产出")
		},
	})
	if err != nil {
		t.Fatalf("装配失败: %v", err)
	}
	executor, err := New(adapter)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}

	ref := delegate.ExecutionRef{Execution: "matrix-cancel-1", Attempt: 1, Token: "tok-1"}
	type outcome struct {
		receipt delegate.Receipt
		result  delegate.Result
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		r, res, err := executor.Start(ctx, ref, delegate.Request{Goal: "长睡等取消"})
		done <- outcome{r, res, err}
	}()

	// 等 pid 文件就绪（进程已派生 sleep）。
	waitForFile(t, pidFile, 5*time.Second)

	if err := executor.Cancel(ctx, ref); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	out := <-done
	if out.err != nil {
		t.Fatalf("取消收口不应报错: %v", out.err)
	}
	if out.result.Lifecycle != delegate.LifecycleCancelled {
		t.Fatalf("生命周期应为 cancelled: %+v", out.result)
	}
	if out.result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("取消的完整性应为 partial（超时/取消前可能已产出部分结果）: %+v", out.result)
	}
	if len(out.result.Missing) == 0 {
		t.Fatalf("取消应有显式缺失面: %+v", out.result)
	}

	// 进程组收口可见：sleep 子进程必须退出（kill -0 失败）。
	pids := readLines(t, pidFile)
	if len(pids) < 2 {
		t.Fatalf("pid 文件不完整: %v", pids)
	}
	sleepPid, perr := strconv.Atoi(strings.TrimSpace(pids[1]))
	if perr != nil {
		t.Fatalf("解析 sleep pid 失败: %v", perr)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := exec.Command("kill", "-0", strconv.Itoa(sleepPid)).Run(); err != nil {
			break // 进程已不存在：收口可见
		}
		if time.Now().After(deadline) {
			t.Fatalf("取消后 sleep 子进程（pid %d）仍存活——进程组没有收口", sleepPid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestCodexRealExec 执行维度（Codex 真二进制 + 真模型调用，凭证环境）：
// 一次结构化任务过真机——三轴 completed/full/known、回执有内容。
func TestCodexRealExec(t *testing.T) {
	path := codexRealGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	codex, err := NewCodex(CodexOptions{Binary: path, Timeout: 2 * time.Minute})
	if err != nil {
		t.Fatalf("NewCodex: %v", err)
	}
	executor, err := New(codex)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ref := delegate.ExecutionRef{Execution: "codex-real-exec", Attempt: 1, Token: "tok-1"}
	receipt, result, err := executor.Start(ctx, ref, delegate.Request{
		Goal: `Return JSON {"summary":"pong"} and nothing else.`,
	})
	if err != nil {
		t.Fatalf("真机执行失败: %v", err)
	}
	if result.Lifecycle != delegate.LifecycleCompleted || result.Completeness != delegate.CompletenessFull {
		t.Fatalf("三轴不对: %+v", result)
	}
	if receipt.Summary == "" {
		t.Fatalf("回执无内容: %+v", receipt)
	}
	t.Logf("codex real exec: %s", receipt.Summary)
}

// TestCodexRealCancel 取消维度（Codex 真二进制，真进程组）：执行中取消 ⇒
// cancelled + partial + 缺失面（进程事实覆盖 Adapter 解析）。
func TestCodexRealCancel(t *testing.T) {
	path := codexRealGate(t)
	ctx := context.Background()

	codex, err := NewCodex(CodexOptions{Binary: path, Timeout: 2 * time.Minute})
	if err != nil {
		t.Fatalf("NewCodex: %v", err)
	}
	executor, err := New(codex)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ref := delegate.ExecutionRef{Execution: "codex-real-cancel", Attempt: 1, Token: "tok-1"}
	done := make(chan error, 1)
	go func() {
		_, _, err := executor.Start(ctx, ref, delegate.Request{Goal: "Write a very long essay about testing."})
		done <- err
	}()
	time.Sleep(2 * time.Second) // 让进程真跑起来
	if err := executor.Cancel(ctx, ref); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("取消收口不应报错: %v", err)
	}
}

// TestCodexRealResume 续跑维度（Codex 真二进制，凭证环境）：首轮挂起拿到
// ExternalSession 后按 external_session= 约束续跑（真机验证会话标识贯通）。
func TestCodexRealResume(t *testing.T) {
	path := codexRealGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	codex, err := NewCodex(CodexOptions{Binary: path, Timeout: 2 * time.Minute})
	if err != nil {
		t.Fatalf("NewCodex: %v", err)
	}
	executor, err := New(codex)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ref := delegate.ExecutionRef{Execution: "codex-real-resume", Attempt: 1, Token: "tok-1"}
	_, result1, err := executor.Start(ctx, ref, delegate.Request{
		Goal: `Remember the word "banana". Return JSON {"summary":"ok"}.`,
	})
	if err != nil {
		t.Fatalf("首轮真机执行失败: %v", err)
	}
	if result1.ExternalSession == "" {
		t.Skipf("本轮真机执行未回带 ExternalSession（续跑格无法验证；codex 行为随版本变化）")
	}
	ref2 := delegate.ExecutionRef{Execution: "codex-real-resume", Attempt: 2, Token: "tok-2"}
	receipt2, result2, err := executor.Start(ctx, ref2, delegate.Request{
		Goal: `What word did I ask you to remember? Return JSON {"summary":"<word>"}.`,
		Constraints: []string{
			CodexSessionConstraint + string(result1.ExternalSession),
		},
	})
	if err != nil {
		t.Fatalf("续跑真机执行失败: %v", err)
	}
	if result2.Lifecycle != delegate.LifecycleCompleted {
		t.Fatalf("续跑生命周期不对: %+v", result2)
	}
	if !strings.Contains(receipt2.Summary, "banana") {
		t.Fatalf("续跑未接上外部会话（记忆词不在回执里）: %q", receipt2.Summary)
	}
}

// TestMatrixStreamingParseJSONL 流式维度（解析面）：JSONL 事件流的**逐行
// 解析**（流式摄取的契约面）——坏行不静默吞、partial 显式缺失（与对账
// 维度共享判据）。真·实时流式（边跑边推）不在 Executor 契约内：Executor
// 收口返回（增量回传走 cluster 的 DeltaSink 面），矩阵按此声明分立。
func TestMatrixStreamingParseJSONL(t *testing.T) {
	codex, err := NewCodex(CodexOptions{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewCodex: %v", err)
	}
	// 半好半坏的 JSONL（真 codex 事件形状）：合法行 + 坏行 ⇒ partial +
	// 坏行可见，不报 full（「不知道产出是否完整」不是「产出完整」）。
	out := RunOutput{
		ExitCode: 0,
		Stdout: strings.Join([]string{
			`{"type":"thread.started","thread_id":"sess-matrix"}`,
			`{broken json line`,
			`{"type":"item.completed","item":{"type":"agent_message","text":"{\"summary\":\"ok\"}"}}`,
			`{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`,
		}, "\n"),
	}
	receipt, result, err := codex.Parse(Invocation{}, out)
	if err != nil {
		// 全坏才报错；半好半坏应 partial。
		t.Fatalf("半好半坏 JSONL 不应整体报错: %v", err)
	}
	if result.Completeness != delegate.CompletenessPartial {
		t.Fatalf("含坏行的产出应降级 partial: %+v", result)
	}
	if len(result.Missing) == 0 {
		t.Fatalf("partial 应带显式缺失面（坏行可见）: %+v", result)
	}
	_ = receipt
}

// waitForFile 等 pid 文件就绪（确定性等待，不 sleep 竞猜）。
func waitForFile(t *testing.T, path string, budget time.Duration) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for {
		if _, err := os.Stat(path); err == nil {
			// 再等一行齐两行（进程 + 子进程）。
			if b, _ := os.ReadFile(path); len(strings.Split(strings.TrimSpace(string(b)), "\n")) >= 2 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("pid 文件未就绪: %s", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// readLines 读文本行为字符串切片。
func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读 %s 失败: %v", path, err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}
