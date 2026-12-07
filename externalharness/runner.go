package externalharness

import (
	"context"
	"time"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/procx"
)

// Runner 一次外部执行的进程/容器后端。
//
// 默认实现是本机 procx；宿主可注入容器/远程实现（见 externalharness/container）。
// 判据不变：返回 error 且 ExitCode<0 且非 Timeout/Cancelled = 基础设施故障
// （进程没跑起来）；Timeout/Cancelled 是合法结果；ExitCode>=0 是执行体事实。
type Runner interface {
	Run(ctx context.Context, inv Invocation) (RunOutput, error)
}

// procxRunner 本机进程组托管（原有行为）。
type procxRunner struct{}

func (procxRunner) Run(ctx context.Context, inv Invocation) (RunOutput, error) {
	started := time.Now()
	res, runErr := procx.RunDetailed(ctx, procx.RunRequest{
		Argv:      inv.Argv,
		Dir:       inv.Dir,
		Env:       inv.Env,
		Timeout:   inv.Timeout,
		MaxStdout: inv.MaxStdout,
	})
	return RunOutput{
		Stdout:          res.Stdout,
		Stderr:          res.Stderr,
		ExitCode:        res.ExitCode,
		TimedOut:        errors.Is(runErr, procx.ErrTimeout),
		Cancelled:       errors.Is(runErr, procx.ErrCanceled),
		StdoutTruncated: res.StdoutTruncated,
		StderrTruncated: res.StderrTruncated,
		Duration:        time.Since(started),
	}, runErr
}

// WithRunner 注入执行后端（nil = 拒绝，不静默回落到本机）。
func WithRunner(r Runner) Option {
	return func(e *Executor) error {
		if r == nil {
			return errors.New("externalharness: Runner 为 nil（执行后端不能静默回落）")
		}
		e.runner = r
		return nil
	}
}
