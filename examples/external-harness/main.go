// examples/external-harness —— 多引擎委派最小可跑示例（离线、无模型调用）。
//
// 两个独立进程执行体（sh / python3）通过同一份 externalharness Adapter /
// Executor 契约完成同一结构化任务，输出一致的结论。真实 Agent CLI 的接入
// 矩阵与阻塞说明见 docs/EXTERNAL-HARNESS.md。
//
// 生命周期: Experimental
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"

	"github.com/yi-nology/goagent-runtime/externalharness"
)

func main() {
	ctx := context.Background()
	ref := delegate.ExecutionRef{Execution: "example-harness", Attempt: 1, Token: "tok-1"}
	req := delegate.Request{Goal: "summarize", Needs: []delegate.Capability{"structured-task"}}

	adapters := []*externalharness.CLIAdapter{
		demoAdapter("sh", []string{"-c", "echo demo 1.0"}, func(goal string) []string {
			return []string{"sh", "-c", `printf '{"summary":"done:%s"}' "$1"`, "sh", goal}
		}),
		demoAdapter("python3", []string{"--version"}, func(goal string) []string {
			const script = `import json,sys; print(json.dumps({"summary":"done:"+sys.argv[1]}))`
			return []string{"python3", "-c", script, goal}
		}),
	}
	for _, adapter := range adapters {
		if err := adapter.Health(ctx); err != nil {
			log.Fatalf("健康检查失败（%s）：%v", adapter.ID(), err)
		}
		version, err := adapter.Version(ctx)
		if err != nil {
			log.Fatalf("版本探测失败（%s）：%v", adapter.ID(), err)
		}
		exec, err := externalharness.New(adapter)
		if err != nil {
			log.Fatalf("装配执行器失败（%s）：%v", adapter.ID(), err)
		}
		receipt, result, err := exec.Start(ctx, ref, req)
		if err != nil {
			log.Fatalf("执行失败（%s）：%v", adapter.ID(), err)
		}
		fmt.Printf("%s (%s): status=%s lifecycle=%s summary=%q\n",
			adapter.ID(), version, receipt.Status, result.Lifecycle, receipt.Summary)
	}
}

func demoAdapter(binary string, versionArgs []string, argv func(goal string) []string) *externalharness.CLIAdapter {
	adapter, err := externalharness.NewCLI(externalharness.CLIConfig{
		ID:           "demo-" + binary,
		Binary:       binary,
		VersionArgs:  versionArgs,
		Offer:        delegate.Offer{Name: "demo-" + binary, Provides: []delegate.Capability{"structured-task"}},
		ResumePolicy: delegate.ResumeUnsupported,
		Build: func(_ context.Context, req delegate.Request) (externalharness.Invocation, error) {
			return externalharness.Invocation{Argv: argv(req.Goal), Timeout: 10 * time.Second}, nil
		},
		Parse: func(_ externalharness.Invocation, out externalharness.RunOutput) (delegate.Receipt, delegate.Result, error) {
			if out.ExitCode != 0 {
				return delegate.Receipt{}, delegate.Result{}, errors.Newf("示例执行体退出码 %d：%s", out.ExitCode, out.Stderr)
			}
			var body struct {
				Summary string `json:"summary"`
			}
			if err := json.Unmarshal([]byte(strings.TrimSpace(out.Stdout)), &body); err != nil {
				return delegate.Receipt{}, delegate.Result{}, errors.Wrap(err, "示例执行体输出不是合法 JSON")
			}
			return delegate.Receipt{Status: delegate.StatusCompleted, Summary: body.Summary},
				delegate.Result{Lifecycle: delegate.LifecycleCompleted, Completeness: delegate.CompletenessFull, Certainty: delegate.CertaintyKnown},
				nil
		},
	})
	if err != nil {
		log.Fatalf("装配示例 Adapter 失败：%v", err)
	}
	return adapter
}
