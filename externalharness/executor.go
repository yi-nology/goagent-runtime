package externalharness

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// Executor 把一个 Adapter 装配成 kernel 的 `delegate.Executor`。
//
// 它只做四件事：能力闸（提交前重校验）、进程托管（procx 进程组纪律）、
// 结果归并（超时/取消/截断覆盖解析结果）、契约校验（回执与结果三轴自洽）。
// 不做：命令构造、输出协议解释、会话握手——那三件归 Adapter。
type Executor struct {
	adapter Adapter

	observer Observer
	machine  string
	runner   Runner

	mu      sync.Mutex
	running map[string]context.CancelFunc
}

// Option 执行器装配项。
type Option func(*Executor) error

// New 装配一个执行器。
func New(adapter Adapter, opts ...Option) (*Executor, error) {
	if adapter == nil {
		return nil, errors.New("externalharness: Adapter 为 nil（执行器没有可驱动的协议面）")
	}
	e := &Executor{adapter: adapter, runner: procxRunner{}, running: make(map[string]context.CancelFunc)}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(e); err != nil {
			return nil, err
		}
	}
	return e, nil
}

// observe 发一条生命周期事件（nil observer = no-op）。
func (e *Executor) observe(ev Event) {
	if e.observer != nil {
		e.observer(ev)
	}
}

// Offer 实现 delegate.Executor。
func (e *Executor) Offer() delegate.Offer { return e.adapter.Offer() }

// ResumePolicy 实现 delegate.Executor。
func (e *Executor) ResumePolicy() delegate.ResumePolicy { return e.adapter.ResumePolicy() }

// Start 实现 delegate.Executor：同步收敛，异步由调用方放 goroutine。
//
// 能力在入口重新校验：路由层判过一次不等于执行入口不用判（中间可能换过
// offer）；能力不足返回 ErrUnsupported 且**零执行**。
func (e *Executor) Start(
	ctx context.Context,
	ref delegate.ExecutionRef,
	req delegate.Request,
) (delegate.Receipt, delegate.Result, error) {
	if e == nil || e.adapter == nil {
		return delegate.Receipt{}, delegate.Result{}, errors.New("externalharness: 执行器未装配")
	}
	if err := ref.Validate(); err != nil {
		return delegate.Receipt{}, delegate.Result{}, err
	}
	if err := e.Offer().Accept(req); err != nil {
		return delegate.Receipt{}, delegate.Result{}, err
	}
	inv, err := e.adapter.Invocation(ctx, req)
	if err != nil {
		return delegate.Receipt{}, delegate.Result{}, errors.Wrap(err, "externalharness: 构造执行规格失败")
	}
	// 执行身份由 kernel 铸造（delegate.ExecutionRef），本仓只做**透传接线**：
	// 容器 Runner 据此派生稳定资源名/幂等键（externalharness/container 的
	// stableExecutionID），并把同一个值当作调用对账锚（CallID）。
	//
	// 不接的后果（issue #120）：Invocation.ExecutionID 恒空 ⇒ 每次经容器
	// Runner 的执行都落在 SessionSpec.ExecutionID="" 的**非幂等路径**上
	// （创建响应丢失后重试会产出第二份驻留环境，只靠 TTL 兜底回收），
	// Detail["call_id"] 对账锚也恒空，宿主无法按 execution 归并。
	//
	// 身份只有一处来源：kernel 的 ref.Execution。Adapter 自填的同名字段一律
	// 被覆盖——两个身份源就是两套口径。
	//
	// 注：inv.Session 是**外部执行体侧**的会话标识（Harness 自己的会话，
	// 由宿主经 Request.Constraints 带入），不是委派身份，也不在 kernel 的
	// ExecutionRef / Request 里 ⇒ 仍归 Adapter 自填，与本字段不是一回事。
	inv.ExecutionID = string(ref.Execution)
	if len(inv.Argv) == 0 || strings.TrimSpace(inv.Argv[0]) == "" {
		return delegate.Receipt{}, delegate.Result{}, errors.New("externalharness: 执行规格没有 argv")
	}

	started := time.Now()
	var (
		runUsage      Usage
		usageReported bool
	)
	e.observe(Event{
		Type:      EventStarted,
		Execution: ref.Execution,
		Attempt:   ref.Attempt,
		Executor:  e.adapter.ID(),
		Machine:   e.machine,
		Session:   inv.Session,
		StartedAt: started,
	})
	finish := func(receipt delegate.Receipt, result delegate.Result, runErr error) (delegate.Receipt, delegate.Result, error) {
		session := result.ExternalSession
		if session == "" {
			session = inv.Session
		}
		e.observe(Event{
			Type:          EventFinished,
			Execution:     ref.Execution,
			Attempt:       ref.Attempt,
			Executor:      e.adapter.ID(),
			Machine:       e.machine,
			Session:       session,
			Receipt:       receipt,
			Result:        result,
			StartedAt:     started,
			EndedAt:       time.Now(),
			Err:           runErr,
			Usage:         runUsage,
			UsageReported: usageReported,
		})
		return receipt, result, runErr
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	key := refKey(ref)
	e.track(key, cancel)
	defer e.untrack(key)

	out, runErr := e.runner.Run(runCtx, inv)

	// 启动/托管失败（既不是退出码，也不是超时/取消）⇒ 产不出回执；
	// 这是宿主侧的基础设施故障，按 error 上抛，不伪造一个 failed 结果。
	if runErr != nil && !out.TimedOut && !out.Cancelled && out.ExitCode < 0 {
		return finish(delegate.Receipt{}, delegate.Result{}, errors.Wrap(runErr, "externalharness: 进程启动失败"))
	}
	if reporter, ok := e.adapter.(UsageReporter); ok {
		runUsage, usageReported = reporter.Usage(inv, out)
	}
	receipt, result, ferr := e.finalize(inv, out)
	return finish(receipt, result, ferr)
}

// Cancel 实现 delegate.Executor：取消当前尝试。
//
// 找不到在途尝试不报错（已经结束的尝试无取消面）；真正的「取消 vs 完成」
// 竞争由存储侧终态独占闸裁决，执行器只负责把进程组收掉。
func (e *Executor) Cancel(_ context.Context, ref delegate.ExecutionRef) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	e.mu.Lock()
	cancel := e.running[refKey(ref)]
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (e *Executor) finalize(inv Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
	receipt, result, parseErr := e.adapter.Parse(inv, out)
	if parseErr != nil {
		// 输出不可解析：若有进程事实可依，合成失败结果；否则把解析错误上抛
		// （「解析不了」与「执行失败」是两件事，不能都写成 failed）。
		if out.ExitCode < 0 && !out.TimedOut && !out.Cancelled {
			return delegate.Receipt{}, delegate.Result{}, errors.Wrap(parseErr, "externalharness: 输出解析失败")
		}
		receipt, result = synthesize(out, parseErr.Error())
	}

	applyProcessFacts(out, &receipt, &result)

	if err := receipt.Validate(); err != nil {
		return delegate.Receipt{}, delegate.Result{}, errors.Wrap(err, "externalharness: Adapter 产出的回执不自洽")
	}
	if err := result.Validate(); err != nil {
		return delegate.Receipt{}, delegate.Result{}, errors.Wrap(err, "externalharness: Adapter 产出的结果三轴不自洽")
	}
	return receipt, result, nil
}

// synthesize 在输出不可解析时按进程事实合成一份最小结果。
//
// 协议解析失败 ⇒ 产出内容不可知 ⇒ 一律 partial + 显式缺失面，**不报 full**
// （issue #177 §4 第 4 条：「解析不了」与「执行失败」是两件事，而「不知道
// 产出是否完整」更不能写成完整成功）。
func synthesize(out RunOutput, reason string) (delegate.Receipt, delegate.Result) {
	reason = joinReason(reason, tail(out.Stderr))
	if strings.TrimSpace(reason) == "" {
		reason = "外部执行失败（无输出）"
	}
	result := delegate.Result{
		Lifecycle:    delegate.LifecycleFailed,
		Completeness: delegate.CompletenessPartial,
		Certainty:    delegate.CertaintyKnown,
		Reason:       reason,
		Missing:      []string{"输出协议无法解析：无法确认执行产出是否完整"},
	}
	switch {
	case out.TimedOut:
		result.Lifecycle = delegate.LifecycleTimeout
		result.Missing = appendOnce(result.Missing, "执行超时：请求范围内的工作未完成")
	case out.Cancelled:
		result.Lifecycle = delegate.LifecycleCancelled
		result.Missing = appendOnce(result.Missing, "执行被取消：请求范围内的工作未完成")
	}
	return delegate.Receipt{Status: delegate.StatusFailed, Failure: reason}, result
}

// applyProcessFacts 用进程事实覆盖 Adapter 的解析结果。
//
// 三条不可协商：超时不是完成、取消不是完成、截断不是完整成功。
// 超时/取消前可能已产出部分结果（kernel v0.81.1 起 Completeness 与
// Lifecycle 正交）⇒ 一律报 partial + 缺失面，不能把「没跑完」写成 full。
// Adapter 解析出的 Summary/Artifacts 在非完成态保留，但生命周期与完整性
// 以进程事实为准。
func applyProcessFacts(out RunOutput, receipt *delegate.Receipt, result *delegate.Result) {
	switch {
	case out.TimedOut:
		reason := joinReason("执行超时", tail(out.Stderr))
		*receipt = delegate.Receipt{Status: delegate.StatusFailed, Failure: reason}
		*result = delegate.Result{
			Lifecycle:       delegate.LifecycleTimeout,
			Completeness:    delegate.CompletenessPartial,
			Certainty:       delegate.CertaintyKnown,
			Reason:          reason,
			Missing:         appendOnce(result.Missing, "执行超时：请求范围内的工作未完成"),
			ExternalSession: result.ExternalSession,
			UsageReporting:  result.UsageReporting,
			Artifacts:       result.Artifacts,
		}
		return
	case out.Cancelled:
		reason := joinReason("执行被取消", tail(out.Stderr))
		*receipt = delegate.Receipt{Status: delegate.StatusFailed, Failure: reason}
		*result = delegate.Result{
			Lifecycle:       delegate.LifecycleCancelled,
			Completeness:    delegate.CompletenessPartial,
			Certainty:       delegate.CertaintyKnown,
			Reason:          reason,
			Missing:         appendOnce(result.Missing, "执行被取消：请求范围内的工作未完成"),
			ExternalSession: result.ExternalSession,
			UsageReporting:  result.UsageReporting,
			Artifacts:       result.Artifacts,
		}
		return
	}

	if !out.Truncated() {
		return
	}
	if result.Lifecycle == delegate.LifecycleCompleted {
		result.Completeness = delegate.CompletenessPartial
		result.Missing = appendOnce(result.Missing, "stdout/stderr 截断（采集上限）")
		return
	}
	result.Reason = joinReason(result.Reason, "输出被截断")
}

func appendOnce(items []string, item string) []string {
	for _, existing := range items {
		if existing == item {
			return items
		}
	}
	return append(items, item)
}

func joinReason(parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		if s := strings.TrimSpace(part); s != "" {
			kept = append(kept, s)
		}
	}
	return strings.Join(kept, "；")
}

// tail 取 stderr 尾部做人读原因（限长，避免把整段日志塞进结果）。
//
// 截断点对齐到码点边界（TruncateTail）：stderr 是外部执行体的原始字节流，
// 按字节切会把中文腰斩成非法 UTF-8 —— 进 Reason 后下游序列化出替换符，
// 截断样本不可读、不可 grep（issue #133）。
func tail(s string) string {
	const limit = 512
	s = strings.TrimSpace(s)
	if len(s) <= limit {
		return s
	}
	return "…" + TruncateTail(s, limit)
}

func refKey(ref delegate.ExecutionRef) string {
	return string(ref.Execution) + "|" + strconv.FormatUint(uint64(ref.Attempt), 10) + "|" + ref.Token
}

func (e *Executor) track(key string, cancel context.CancelFunc) {
	e.mu.Lock()
	e.running[key] = cancel
	e.mu.Unlock()
}

func (e *Executor) untrack(key string) {
	e.mu.Lock()
	delete(e.running, key)
	e.mu.Unlock()
}
