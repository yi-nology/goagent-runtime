package externalharness

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/procx"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// CLIConfig 通用 CLI Harness 的装配配置。
//
// 本类型不假设任何具体 CLI 的参数或输出格式：命令怎么拼（Build）、输出怎么
// 解释（Parse）、版本怎么读（VersionParse）全部由宿主提供。它只补齐协议面
// 之外的三件恒定事实：版本/健康探测、能力与续跑声明、与 Executor 的接缝。
type CLIConfig struct {
	// ID Harness 标识（留痕与能力矩阵用）。
	ID string
	// Binary 可执行文件路径或 PATH 中的名字。
	Binary string
	// VersionArgs 版本探测参数（必须非空；不支持的 CLI 用 --help 也行）。
	VersionArgs []string
	// VersionParse 版本输出解析（nil = 取 stdout 首行去空白）。
	VersionParse func(stdout string) (string, error)
	// HealthArgs 健康检查参数（nil = VersionArgs；健康检查仍会先做二进制存在性）。
	HealthArgs []string
	// ProbeEnv 版本/健康探测的环境白名单（nil = PATH / HOME）。
	ProbeEnv []string
	// ProbeTimeout 版本/健康探测超时（<=0 = 5s）。
	ProbeTimeout time.Duration
	// Offer 能力声明（与 delegate.Route 同一份宿主词表）。
	Offer delegate.Offer
	// ResumePolicy 续跑声明（不支持也必须显式写 unsupported）。
	ResumePolicy delegate.ResumePolicy
	// Build 构造一次执行规格。
	Build func(ctx context.Context, req delegate.Request) (Invocation, error)
	// Parse 解释一次进程结果（结构化输出必须自校验，不得宽松放行）。
	Parse func(inv Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error)
}

// CLIAdapter delegate.Adapter 的通用 CLI 骨架。
//
// 它把「版本/健康探测」与「能力/续跑声明」也纳入 Adapter 契约：宿主的
// CLI Adapter 不必各自重写 exec.LookPath、超时与错误归口。
type CLIAdapter struct {
	cfg CLIConfig
}

// NewCLI 装配通用 CLI Adapter。
func NewCLI(cfg CLIConfig) (*CLIAdapter, error) {
	if strings.TrimSpace(cfg.ID) == "" {
		return nil, errors.New("externalharness: CLI Adapter 缺 ID（留痕与能力矩阵无从定位）")
	}
	if strings.TrimSpace(cfg.Binary) == "" {
		return nil, errors.New("externalharness: CLI Adapter 缺 Binary")
	}
	if len(cfg.VersionArgs) == 0 {
		return nil, errors.New("externalharness: CLI Adapter 缺 VersionArgs（版本探测是健康检查的判据面）")
	}
	if cfg.Build == nil {
		return nil, errors.New("externalharness: CLI Adapter 缺 Build（无法构造执行规格）")
	}
	if cfg.Parse == nil {
		return nil, errors.New("externalharness: CLI Adapter 缺 Parse（输出无人解释）")
	}
	if strings.TrimSpace(cfg.Offer.Name) == "" {
		return nil, errors.New("externalharness: CLI Adapter 的 Offer 没有名字（留痕无从定位）")
	}
	if !cfg.ResumePolicy.Valid() {
		return nil, fmt.Errorf("externalharness: CLI Adapter 的续跑声明 %q 不在词表内", cfg.ResumePolicy)
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 5 * time.Second
	}
	if len(cfg.ProbeEnv) == 0 {
		cfg.ProbeEnv = []string{"PATH", "HOME"}
	}
	return &CLIAdapter{cfg: cfg}, nil
}

// ID 实现 Adapter。
func (c *CLIAdapter) ID() string { return c.cfg.ID }

// Offer 实现 Adapter。
func (c *CLIAdapter) Offer() delegate.Offer { return c.cfg.Offer }

// ResumePolicy 实现 Adapter。
func (c *CLIAdapter) ResumePolicy() delegate.ResumePolicy { return c.cfg.ResumePolicy }

// Invocation 实现 Adapter。
func (c *CLIAdapter) Invocation(ctx context.Context, req delegate.Request) (Invocation, error) {
	return c.cfg.Build(ctx, req)
}

// Parse 实现 Adapter。
func (c *CLIAdapter) Parse(inv Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
	return c.cfg.Parse(inv, out)
}

// Version 探测 Harness 版本。
func (c *CLIAdapter) Version(ctx context.Context) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, c.cfg.ProbeTimeout)
	defer cancel()
	out, err := c.probe(probeCtx, c.cfg.VersionArgs)
	if err != nil {
		return "", err
	}
	if c.cfg.VersionParse != nil {
		version, perr := c.cfg.VersionParse(out.Stdout)
		if perr != nil {
			return "", errors.Wrap(perr, "externalharness: 版本输出解析失败")
		}
		return version, nil
	}
	line := firstLine(out.Stdout)
	if line == "" {
		return "", errors.New("externalharness: 版本探测没有输出")
	}
	return line, nil
}

// Health 健康检查：二进制存在且版本可解析。
//
// 不检查登录/额度——那是执行期事实，不是「二进制是否可用」；把它塞进健康
// 检查会让一个能跑离线任务的 Harness 被误判为不健康。
func (c *CLIAdapter) Health(ctx context.Context) error {
	if _, err := exec.LookPath(c.cfg.Binary); err != nil {
		return errors.Wrap(err, "externalharness: Harness 二进制不可用（"+c.cfg.Binary+"）")
	}
	if _, err := c.Version(ctx); err != nil {
		return errors.Wrap(err, "externalharness: Harness 健康检查失败（"+c.cfg.ID+"）")
	}
	return nil
}

// probe 跑一次版本/健康探测命令。
func (c *CLIAdapter) probe(ctx context.Context, args []string) (RunOutput, error) {
	argv := append([]string{c.cfg.Binary}, args...)
	res, err := procx.RunDetailed(ctx, procx.RunRequest{
		Argv:      argv,
		Env:       c.cfg.ProbeEnv,
		Timeout:   c.cfg.ProbeTimeout,
		MaxStdout: 64 << 10,
	})
	if err != nil {
		if errors.Is(err, procx.ErrTimeout) {
			return RunOutput{}, errors.New("externalharness: 版本探测超时")
		}
		return RunOutput{}, errors.Wrap(err, "externalharness: 版本探测执行失败")
	}
	out := RunOutput{
		Stdout:          res.Stdout,
		Stderr:          res.Stderr,
		ExitCode:        res.ExitCode,
		StdoutTruncated: res.StdoutTruncated,
		StderrTruncated: res.StderrTruncated,
	}
	if res.ExitCode != 0 {
		return out, fmt.Errorf("externalharness: 版本探测退出码 %d（%s）", res.ExitCode, tail(res.Stderr))
	}
	return out, nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}
