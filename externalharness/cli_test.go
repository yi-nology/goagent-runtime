package externalharness

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/delegate"
)

func TestCLIVersionAndHealth(t *testing.T) {
	cli, err := NewCLI(testCLIConfig())
	if err != nil {
		t.Fatalf("装配失败：%v", err)
	}
	version, err := cli.Version(context.Background())
	if err != nil {
		t.Fatalf("版本探测失败：%v", err)
	}
	if version != "fake-cli 1.2.3" {
		t.Fatalf("版本 = %q，期望 %q", version, "fake-cli 1.2.3")
	}
	if err := cli.Health(context.Background()); err != nil {
		t.Fatalf("健康检查失败：%v", err)
	}
}

func TestCLIHealthMissingBinary(t *testing.T) {
	cfg := testCLIConfig()
	cfg.Binary = "definitely-not-a-real-binary-goagent-runtime"
	cli, err := NewCLI(cfg)
	if err != nil {
		t.Fatalf("装配失败：%v", err)
	}
	if err := cli.Health(context.Background()); err == nil || !strings.Contains(err.Error(), "不可用") {
		t.Fatalf("缺失二进制必须报「不可用」，得到 %v", err)
	}
}

func TestCLIValidateConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  CLIConfig
	}{
		{"缺 ID", func() CLIConfig { c := testCLIConfig(); c.ID = ""; return c }()},
		{"缺 Binary", func() CLIConfig { c := testCLIConfig(); c.Binary = ""; return c }()},
		{"缺 VersionArgs", func() CLIConfig { c := testCLIConfig(); c.VersionArgs = nil; return c }()},
		{"缺 Build", func() CLIConfig { c := testCLIConfig(); c.Build = nil; return c }()},
		{"缺 Parse", func() CLIConfig { c := testCLIConfig(); c.Parse = nil; return c }()},
		{"Offer 无名", func() CLIConfig { c := testCLIConfig(); c.Offer.Name = ""; return c }()},
		{"续跑声明非法", func() CLIConfig { c := testCLIConfig(); c.ResumePolicy = "bogus"; return c }()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := NewCLI(c.cfg); err == nil {
				t.Fatal("非法配置被放行")
			}
		})
	}
}

func TestCLIInvocationAndParse(t *testing.T) {
	cli, err := NewCLI(testCLIConfig())
	if err != nil {
		t.Fatal(err)
	}
	inv, err := cli.Invocation(context.Background(), delegate.Request{Goal: "hello"})
	if err != nil {
		t.Fatalf("构造执行规格失败：%v", err)
	}
	if !strings.Contains(strings.Join(inv.Argv, " "), "hello") {
		t.Fatalf("argv 没带目标：%v", inv.Argv)
	}
	receipt, result, err := cli.Parse(inv, RunOutput{Stdout: `{"summary":"done"}`, ExitCode: 0})
	if err != nil {
		t.Fatalf("解析失败：%v", err)
	}
	if receipt.Status != delegate.StatusCompleted || result.Lifecycle != delegate.LifecycleCompleted {
		t.Fatalf("解析结果 = %+v / %+v", receipt, result)
	}
}

func TestCLIVersionFailure(t *testing.T) {
	cfg := testCLIConfig()
	cfg.VersionArgs = []string{"-test.run=^TestCLIHelperProcess$", "--", "fail"}
	cli, err := NewCLI(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Version(context.Background()); err == nil {
		t.Fatal("版本探测非零退出必须报错")
	}
}

// testCLIConfig 用当前测试二进制当假 CLI：跨平台、无外部依赖。
func testCLIConfig() CLIConfig {
	helper := []string{os.Args[0], "-test.run=^TestCLIHelperProcess$", "--"}
	return CLIConfig{
		ID:           "fake-cli",
		Binary:       os.Args[0],
		VersionArgs:  append(append([]string{}, helper[1:]...), "version"),
		Offer:        delegate.Offer{Name: "fake-cli", Provides: []delegate.Capability{CapStructuredOutput}},
		ResumePolicy: delegate.ResumeUnsupported,
		ProbeTimeout: 5 * time.Second,
		Build: func(_ context.Context, req delegate.Request) (Invocation, error) {
			return Invocation{
				Argv:    append(append([]string{}, helper...), "run", req.Goal),
				Timeout: 5 * time.Second,
			}, nil
		},
		Parse: func(_ Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
			var body struct {
				Summary string `json:"summary"`
			}
			if err := json.Unmarshal([]byte(out.Stdout), &body); err != nil {
				return delegate.Receipt{}, delegate.Result{}, err
			}
			return delegate.Receipt{Status: delegate.StatusCompleted, Summary: body.Summary},
				delegate.Result{
					Lifecycle:    delegate.LifecycleCompleted,
					Completeness: delegate.CompletenessFull,
					Certainty:    delegate.CertaintyKnown,
				}, nil
		},
	}
}

// TestCLIHelperProcess 被子进程复用；父测试进程没有 `--` 标记时直接返回。
func TestCLIHelperProcess(t *testing.T) {
	idx := -1
	for i, arg := range os.Args {
		if arg == "--" {
			idx = i
			break
		}
	}
	if idx < 0 || idx+1 >= len(os.Args) {
		return
	}
	switch os.Args[idx+1] {
	case "version":
		fmt.Fprint(os.Stdout, "fake-cli 1.2.3\n")
	case "run":
		goal := ""
		if idx+2 < len(os.Args) {
			goal = os.Args[idx+2]
		}
		fmt.Fprintf(os.Stdout, `{"summary":%q}`+"\n", "done: "+goal)
	case "fail":
		fmt.Fprint(os.Stderr, "boom")
		os.Exit(1)
	default:
		os.Exit(2)
	}
}
