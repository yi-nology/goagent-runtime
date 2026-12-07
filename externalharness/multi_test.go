package externalharness_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"

	"github.com/yi-nology/goagent-runtime/externalharness"
)

// TestTwoExternalExecutorsSameTask 用两个**独立进程执行体**（sh / python3）
// 完成同一结构化任务，证明多引擎委派走同一 adapter/executor 契约。
//
// 这不是「纸面支持」：两条路径都是真子进程 + 真 JSON 结构化输出；真实
// Agent CLI（Codex/Claude/OpenCode）的接入矩阵见 docs/EXTERNAL-HARNESS.md。
func TestTwoExternalExecutorsSameTask(t *testing.T) {
	ctx := context.Background()
	ref := delegate.ExecutionRef{Execution: "exec-multi", Attempt: 1, Token: "tok-1"}
	req := delegate.Request{Goal: "summarize", Needs: []delegate.Capability{"structured-task"}}

	sh := mustDemoAdapter(t, "sh", func(goal string) []string {
		return []string{"sh", "-c", `printf '{"summary":"done:%s"}' "$1"`, "sh", goal}
	})
	py := mustDemoAdapter(t, "python3", func(goal string) []string {
		const script = `import json,sys; print(json.dumps({"summary":"done:"+sys.argv[1]}))`
		return []string{"python3", "-c", script, goal}
	})

	var receipts []delegate.Receipt
	for _, adapter := range []*externalharness.CLIAdapter{sh, py} {
		exec, err := externalharness.New(adapter)
		if err != nil {
			t.Fatalf("装配执行器失败（%s）：%v", adapter.ID(), err)
		}
		receipt, result, err := exec.Start(ctx, ref, req)
		if err != nil {
			t.Fatalf("执行失败（%s）：%v", adapter.ID(), err)
		}
		if result.Lifecycle != delegate.LifecycleCompleted || result.Completeness != delegate.CompletenessFull {
			t.Fatalf("结果三轴不对（%s）：%+v", adapter.ID(), result)
		}
		if receipt.Status != delegate.StatusCompleted || receipt.Summary != "done:summarize" {
			t.Fatalf("结构化回执不对（%s）：%+v", adapter.ID(), receipt)
		}
		receipts = append(receipts, receipt)
	}
	if receipts[0].Summary != receipts[1].Summary {
		t.Fatalf("同一任务两种执行体结论不一致：%q vs %q", receipts[0].Summary, receipts[1].Summary)
	}
}

func mustDemoAdapter(t *testing.T, binary string, argv func(goal string) []string) *externalharness.CLIAdapter {
	t.Helper()
	adapter, err := externalharness.NewCLI(externalharness.CLIConfig{
		ID:           "demo-" + binary,
		Binary:       binary,
		VersionArgs:  []string{"-c", "echo demo 1.0"},
		Offer:        delegate.Offer{Name: "demo-" + binary, Provides: []delegate.Capability{"structured-task"}},
		ResumePolicy: delegate.ResumeUnsupported,
		Build: func(_ context.Context, req delegate.Request) (externalharness.Invocation, error) {
			return externalharness.Invocation{Argv: argv(req.Goal), Timeout: 10 * time.Second}, nil
		},
		Parse: func(_ externalharness.Invocation, out externalharness.RunOutput) (delegate.Receipt, delegate.Result, error) {
			if out.ExitCode != 0 {
				return delegate.Receipt{}, delegate.Result{}, errors.Newf("demo: 退出码 %d: %s", out.ExitCode, out.Stderr)
			}
			var body struct {
				Summary string `json:"summary"`
			}
			if err := json.Unmarshal([]byte(strings.TrimSpace(out.Stdout)), &body); err != nil {
				return delegate.Receipt{}, delegate.Result{}, errors.Wrap(err, "demo: 输出不是合法 JSON")
			}
			return delegate.Receipt{Status: delegate.StatusCompleted, Summary: body.Summary},
				delegate.Result{Lifecycle: delegate.LifecycleCompleted, Completeness: delegate.CompletenessFull, Certainty: delegate.CertaintyKnown},
				nil
		},
	})
	if err != nil {
		t.Fatalf("装配 Adapter 失败：%v", err)
	}
	return adapter
}
