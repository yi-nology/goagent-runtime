package container

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"

	"github.com/yi-nology/goagent-runtime/containerbackend"
	"github.com/yi-nology/goagent-runtime/externalharness"
)

// Config 容器 Runner 装配。
type Config struct {
	// Backend 驻留执行面（必填；宿主注入 containerbackend.SessionBackend）。
	Backend containerbackend.SessionBackend
	// Spec 每次执行的环境声明（必填；Image/Mounts/Budget 由宿主给）。
	// ExecutionID 为空时按委派身份派生稳定的合法标签。
	Spec func(ctx context.Context, inv externalharness.Invocation) (containerbackend.SessionSpec, error)
	// ResolveEnv 把 Adapter 的 Env 白名单解析成字面 K=V（可选；nil = 从
	// 宿主环境按名取值，已含 "=" 的项原样透传）。
	ResolveEnv func(ctx context.Context, inv externalharness.Invocation) ([]string, error)
	// OnDestroyError 会话销毁失败回调（可选；销毁失败不阻断已产出的结果，
	// 但必须可见——驻留对象是泄漏面）。
	OnDestroyError func(error)
}

// Runner 把 externalharness 的 argv 跑进 containerbackend 驻留环境。
type Runner struct {
	cfg Config
}

// New 装配容器 Runner。
func New(cfg Config) (*Runner, error) {
	if cfg.Backend == nil {
		return nil, errors.New("externalharness/container: 缺 SessionBackend（没有执行环境）")
	}
	if cfg.Spec == nil {
		return nil, errors.New("externalharness/container: 缺 Spec 工厂（镜像/挂载/预算无处声明）")
	}
	return &Runner{cfg: cfg}, nil
}

// Run 实现 externalharness.Runner。
func (r *Runner) Run(ctx context.Context, inv externalharness.Invocation) (externalharness.RunOutput, error) {
	spec, err := r.cfg.Spec(ctx, inv)
	if err != nil {
		return externalharness.RunOutput{ExitCode: -1}, errors.Wrap(err, "externalharness/container: 环境声明失败")
	}
	if spec.ExecutionID == "" && inv.ExecutionID != "" {
		spec.ExecutionID = stableExecutionID(inv.ExecutionID)
	}
	if err := spec.Validate(); err != nil {
		return externalharness.RunOutput{ExitCode: -1}, errors.Wrap(err, "externalharness/container: 环境声明不合法")
	}
	sess, err := r.cfg.Backend.Create(ctx, spec)
	if err != nil {
		return externalharness.RunOutput{ExitCode: -1}, errors.Wrap(err, "externalharness/container: 创建驻留环境失败")
	}
	if sess == nil || strings.TrimSpace(sess.ID()) == "" {
		return externalharness.RunOutput{ExitCode: -1}, errors.New("externalharness/container: 后端返回了没有标识的会话")
	}
	defer func() {
		if derr := sess.Destroy(context.WithoutCancel(ctx)); derr != nil && r.cfg.OnDestroyError != nil {
			r.cfg.OnDestroyError(derr)
		}
	}()

	env, err := r.resolveEnv(ctx, inv)
	if err != nil {
		return externalharness.RunOutput{ExitCode: -1}, err
	}
	callCtx := ctx
	if inv.Timeout > 0 {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, inv.Timeout)
		defer cancel()
	}
	started := time.Now()
	res, execErr := sess.Exec(callCtx, containerbackend.SessionCall{
		CallID:  inv.ExecutionID,
		Args:    inv.Argv,
		Env:     env,
		WorkDir: inv.Dir,
		Budget:  sandbox.Budget{WallClock: inv.Timeout},
	})
	out := externalharness.RunOutput{
		Stdout:   res.Stdout,
		Stderr:   res.Stderr,
		ExitCode: res.ExitCode,
		Duration: time.Since(started),
	}
	if !res.OK && out.ExitCode == 0 {
		out.ExitCode = 1
	}
	// 终局改判的优先级：**完成优先**（对齐 procx 侧既判口径，issue #134）。
	//
	// procx（oekit/pkg）的口径：超时/取消只在**执行失败路径**上分类——进程
	// 自己正常跑完（waitErr == nil）时**不看 ctx 的事后状态**，收尾瞬间 ctx
	// 被取消/到期不把一次已完成执行改判成 cancelled/timeout；非零退出、
	// 被中止的失败路径才按 ctx 的状态分类（本地 deadline 先判 → ErrTimeout，
	// 调用方取消 → ErrCanceled）。
	//
	// 本面同款：执行体**自己正常跑完**（无执行错误 + res.OK）时不叠加
	// ctx 的事后标记；执行失败路径（非零退出 / 预算到点 / 通道报错）才判。
	//
	// 为什么不能反过来：结果已在手、退出码正常，却被打上「没跑完」的标记，
	// 会让 Detail 里的事实（result 已产出）与分类（cancelled/timeout）
	// 自相矛盾——「超时不是完成、完成不是超时」的口径要求完成事实优先。
	if !completed(execErr, res) {
		if timedOut(res, callCtx) {
			out.TimedOut = true
		}
		if ctx.Err() == context.Canceled {
			out.Cancelled = true
		}
	}
	if inv.MaxStdout > 0 {
		if len(out.Stdout) > inv.MaxStdout {
			// 切点对齐码点边界：容器 stdout 是原始字节流，按字节切会把中文
			// 腰斩成非法 UTF-8 —— 进事件面 / Trace 后不可读、不可 grep（#133）。
			out.Stdout = externalharness.TruncateHead(out.Stdout, inv.MaxStdout)
			out.StdoutTruncated = true
		}
	}
	if execErr != nil {
		if out.TimedOut || out.Cancelled {
			return out, execErr // 超时/取消是合法结果，Executor 会按标志归类
		}
		return externalharness.RunOutput{ExitCode: -1}, errors.Wrap(execErr, "externalharness/container: 会话执行失败")
	}
	return out, nil
}

// resolveEnv Adapter Env 白名单 → 字面 K=V。
func (r *Runner) resolveEnv(ctx context.Context, inv externalharness.Invocation) ([]string, error) {
	if r.cfg.ResolveEnv != nil {
		return r.cfg.ResolveEnv(ctx, inv)
	}
	host := make(map[string]string)
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			host[k] = v
		}
	}
	out := make([]string, 0, len(inv.Env))
	for _, entry := range inv.Env {
		if strings.Contains(entry, "=") {
			out = append(out, entry)
			continue
		}
		if v, ok := host[entry]; ok {
			out = append(out, entry+"="+v)
		}
	}
	return out, nil
}

// stableExecutionID 委派身份 → 合法标签值（容器资源名/幂等键用）。
func stableExecutionID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return "harness-" + hex.EncodeToString(sum[:10])
}

// completed 报告这次执行是否**干净完成**（procx 同款口径：执行体自己
// 正常跑完）。
//
// 判据两条缺一不可：执行通道没有报错（execErr == nil）**且**执行体自报成功
// （res.OK）——非零退出与预算到点都是「调用自己失败」，仍走失败路径的分类。
func completed(execErr error, res backend.Result) bool {
	return execErr == nil && res.OK
}

// budgetExceeded 后端自报的墙钟预算超限（**执行事实**，与 ctx 的事后状态无关）。
//
// 三份容器实现都在墙钟到点时落 Result{OK=false, Detail{budget_exceeded:
// "wall_clock"}}（见 containerbackend 的 docker/k8s/opensandbox 会话面）——
// 那是容器自己撞了预算，不是一次「收尾瞬间 ctx 竞态」的改判。
func budgetExceeded(res backend.Result) bool {
	d, ok := res.Detail.(map[string]any)
	if !ok {
		return false
	}
	v, _ := d["budget_exceeded"].(string)
	return v == "wall_clock"
}

// timedOut 判调用是否被墙钟预算收场（后端自报的事实或本地 deadline 到点）。
func timedOut(res backend.Result, callCtx context.Context) bool {
	if budgetExceeded(res) {
		return true
	}
	return errors.Is(callCtx.Err(), context.DeadlineExceeded)
}
