package externalharness

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// Codex 能力词表（宿主侧投影；不是 kernel 的第二套词表）。
const (
	CapStructuredOutput delegate.Capability = "structured_output"
	CapStreaming        delegate.Capability = "streaming"
	CapSessionResume    delegate.Capability = "session_resume"
	CapToolExecution    delegate.Capability = "tool_execution"
	CapUsageReporting   delegate.Capability = "usage_reporting"
)

// CodexSessionConstraint 续跑时宿主把上次结果里的 ExternalSession 放进
// Request.Constraints 的键前缀（`external_session=<id>`）。
//
// 为什么用 Constraints 而不是给 Adapter.Invocation 加 Session 入参：续跑是
// **宿主决策**（何时重试、用哪个会话），不是执行器的自动行为；Request 的
// Constraints 本来就是「原样携带、语义由执行方解释」的面。宿主在收到
// Result.ExternalSession 后自己保存，下次 Start 时带上这条约束。
const CodexSessionConstraint = "external_session="

// CodexOptions Codex CLI 的装配选项。
type CodexOptions struct {
	// Binary 可执行文件（缺省 "codex"；测试可注入假二进制）。
	Binary string
	// Sandbox 首次执行的沙箱档位（缺省 "read-only"；续跑沿用会话自带档位）。
	Sandbox string
	// Model 可选模型覆盖（空 = 用 Codex 配置）。
	Model string
	// SchemaPath 可选 JSON Schema 文件；设置后要求最终消息是合法 JSON。
	SchemaPath string
	// Env 子进程环境白名单（缺省 PATH / HOME / CODEX_HOME）。
	Env []string
	// Timeout 单次执行超时（缺省 10 分钟，与 procx 一致）。
	Timeout time.Duration
	// MaxStdout stdout 采集上限（0 = procx 缺省）。
	MaxStdout int
	// ExtraArgs 追加到 exec / exec resume 的参数（宿主按自己的 Codex 配置使用）。
	ExtraArgs []string
}

// Codex Codex CLI 的 Adapter（`codex exec --json` 协议）。
type Codex struct {
	*CLIAdapter
	opts CodexOptions
}

// NewCodex 装配 Codex Adapter。
//
// 只认 `codex exec --json` 的 JSONL 事件面；不 import Codex SDK、不解析
// 供应商内部实现。版本/健康探测走 `codex --version`，不发起模型调用。
func NewCodex(opts CodexOptions) (*Codex, error) {
	opts = normalizeCodexOptions(opts)
	cli, err := NewCLI(CLIConfig{
		ID:           "codex",
		Binary:       opts.Binary,
		VersionArgs:  []string{"--version"},
		VersionParse: parseCodexVersion,
		ProbeEnv:     opts.Env,
		Offer: delegate.Offer{
			Name: "codex",
			Provides: []delegate.Capability{
				CapStructuredOutput, CapStreaming, CapSessionResume,
				CapToolExecution, CapUsageReporting,
			},
		},
		// Codex 的 `exec resume` 只认原会话：不支持跨进程把会话搬到另一台机。
		ResumePolicy: delegate.ResumeSameSession,
		Build: func(_ context.Context, req delegate.Request) (Invocation, error) {
			return codexInvocation(opts, req)
		},
		Parse: func(inv Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
			return parseCodexOutput(opts, inv, out)
		},
	})
	if err != nil {
		return nil, err
	}
	return &Codex{CLIAdapter: cli, opts: opts}, nil
}

// Usage 实现 UsageReporter：从 JSONL 的 usage/token_usage 事件解析 Token 数。
// 只有费用没有 token 数、或数值全零 ⇒ false（unknown，不补零）。
func (*Codex) Usage(_ Invocation, out RunOutput) (Usage, bool) {
	ev := scanCodexEvents(out.Stdout)
	if !ev.Usage {
		return Usage{}, false
	}
	u := Usage{
		PromptTokens:     ev.PromptTokens,
		CompletionTokens: ev.CompletionTokens,
		TotalTokens:      ev.TotalTokens,
	}
	if u.PromptTokens == 0 && u.CompletionTokens == 0 && u.TotalTokens == 0 {
		return Usage{}, false
	}
	if u.TotalTokens == 0 {
		u.TotalTokens = u.PromptTokens + u.CompletionTokens
	}
	return u, true
}

func normalizeCodexOptions(opts CodexOptions) CodexOptions {
	if strings.TrimSpace(opts.Binary) == "" {
		opts.Binary = "codex"
	}
	if strings.TrimSpace(opts.Sandbox) == "" {
		opts.Sandbox = "read-only"
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Minute
	}
	if len(opts.Env) == 0 {
		opts.Env = []string{"PATH", "HOME", "CODEX_HOME"}
	}
	return opts
}

func codexInvocation(opts CodexOptions, req delegate.Request) (Invocation, error) {
	if strings.TrimSpace(req.Goal) == "" {
		return Invocation{}, errors.New("externalharness: Codex 请求缺目标")
	}
	session := codexSessionFromConstraints(req.Constraints)
	args := []string{}
	if session != "" {
		// 续跑：会话的 cwd / 沙箱档位由原会话携带，不在这里重复声明。
		args = append(args, "exec", "resume", "--json", "--skip-git-repo-check")
		if opts.SchemaPath != "" {
			args = append(args, "--output-schema", opts.SchemaPath)
		}
		if opts.Model != "" {
			args = append(args, "--model", opts.Model)
		}
		args = append(args, opts.ExtraArgs...)
		args = append(args, string(session), req.Goal)
	} else {
		args = append(args, "exec", "--json", "--skip-git-repo-check",
			"--sandbox", opts.Sandbox, "--color", "never")
		if req.Cwd != "" {
			args = append(args, "--cd", req.Cwd)
		}
		if opts.SchemaPath != "" {
			args = append(args, "--output-schema", opts.SchemaPath)
		}
		if opts.Model != "" {
			args = append(args, "--model", opts.Model)
		}
		args = append(args, opts.ExtraArgs...)
		args = append(args, req.Goal)
	}
	return Invocation{
		Argv:      append([]string{opts.Binary}, args...),
		Env:       opts.Env,
		Timeout:   opts.Timeout,
		MaxStdout: opts.MaxStdout,
		Session:   session,
	}, nil
}

func codexSessionFromConstraints(constraints []string) delegate.ExternalSessionID {
	for _, c := range constraints {
		if !strings.HasPrefix(c, CodexSessionConstraint) {
			continue
		}
		if id := strings.TrimSpace(strings.TrimPrefix(c, CodexSessionConstraint)); id != "" {
			return delegate.ExternalSessionID(id)
		}
	}
	return ""
}

func parseCodexVersion(stdout string) (string, error) {
	fields := strings.Fields(stdout)
	if len(fields) == 0 {
		return "", errors.New("externalharness: codex --version 没有输出")
	}
	version := fields[len(fields)-1]
	if !strings.HasPrefix(version, "v") && !looksLikeVersion(version) {
		return "", fmt.Errorf("externalharness: codex --version 输出不可解析（%q）", firstLine(stdout))
	}
	return version, nil
}

func looksLikeVersion(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for _, r := range part {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	return true
}
