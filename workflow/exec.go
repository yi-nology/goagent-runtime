package workflow

import (
	"context"
	"sort"
	"strconv"

	oekitflow "github.com/oekit/core/workflow"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"
)

// errGateSuspended 内部控制流：人工闸已提交挂起快照，本次执行到此为止。
// 它不是失败——execute 捕获后返回 waiting_approval 结果（nil 错误）。
var errGateSuspended = errors.New("工作流挂起等待人工决策")

// errSuspensionFailed 挂起快照落库失败（存储侧问题）。与节点执行失败分开：
// 不能重试节点（副作用可能已施加过一半），也不该再提交一个 failed 终态
// 覆盖掉真实原因。
var errSuspensionFailed = errors.New("工作流挂起快照落库失败")

// runnableFunc 把函数适配成 core/workflow 的 Runnable（控制流力学组合点）。
type runnableFunc func(context.Context) error

func (f runnableFunc) Run(ctx context.Context) error { return f(ctx) }

// execute 按计划执行：波次内并行、波次间串行（PipeFlow + ParallelFlow）。
func (e *Engine) execute(ctx context.Context, st *runState, plan checkpoint.Plan) (*Result, error) {
	// Done 只保留内核认作**可信完成**的集合：快照里那些「完成了但依赖不满足」
	// 的记录（重跑级联的产物）在这里被剔除，执行后按实际推进重新登记。
	st.mu.Lock()
	st.done = nil
	st.doneSet = map[string]bool{}
	for _, id := range plan.Skip {
		st.markDone(id)
	}
	for _, id := range plan.Run {
		st.clearNodeProgress(id)
	}
	st.mu.Unlock()

	pipe := oekitflow.NewPipe()
	for _, wave := range e.waves(plan.Run) {
		wave := wave
		pipe.Add(runnableFunc(func(ctx context.Context) error {
			return e.runWave(ctx, st, wave)
		}))
	}
	err := pipe.Run(ctx)
	if err == nil {
		e.emit(ctx, st, EventRunFinished, map[string]any{"status": contract.StatusSucceeded})
		if cerr := e.commit(ctx, st, contract.StatusSucceeded); cerr != nil {
			return e.resultFromState(st), cerr
		}
		return e.resultFromState(st), nil
	}
	if errors.Is(err, errGateSuspended) {
		return e.resultFromState(st), nil
	}
	if errors.Is(err, errSuspensionFailed) {
		return e.resultFromState(st), err
	}
	if ctx.Err() != nil {
		// 取消不是终态：快照保持 running，同 runID 再 Run 即续跑。
		res := e.resultFromState(st)
		res.Status = contract.StatusInterrupted
		return res, errors.Wrap(err, "工作流执行被取消（快照保持可续跑）", "run_id", st.runID)
	}
	e.emit(ctx, st, EventRunFinished, map[string]any{
		"status": contract.StatusFailed, "error": err.Error(),
	})
	if cerr := e.commit(ctx, st, contract.StatusFailed); cerr != nil {
		err = errors.Append(err, cerr)
	}
	return e.resultFromState(st), err
}

// runWave 执行一个波次。
//
// 单节点波次直接跑；含人工闸的波次退化为**顺序执行**（挂起是控制流停止点，
// 并行兄弟被连带取消会白白丢弃已完成的工作）；其余多节点波次走
// ParallelFlow 并行 + 波次末一次提交。
func (e *Engine) runWave(ctx context.Context, st *runState, ids []string) error {
	if len(ids) == 1 {
		if err := e.runNode(ctx, st, ids[0]); err != nil {
			return err
		}
		return e.commit(ctx, st, contract.StatusRunning)
	}
	if e.waveHasGate(ids) {
		for _, id := range ids {
			if err := e.runNode(ctx, st, id); err != nil {
				return err
			}
			if err := e.commit(ctx, st, contract.StatusRunning); err != nil {
				return err
			}
		}
		return nil
	}
	maxProcs := e.cfg.MaxParallel
	if maxProcs <= 0 {
		maxProcs = oekitflow.UnboundedConcurrency
	}
	parallel := oekitflow.NewParallel(maxProcs)
	for _, id := range ids {
		id := id
		parallel.Add(runnableFunc(func(ctx context.Context) error {
			return e.runNode(ctx, st, id)
		}))
	}
	if err := parallel.Run(ctx); err != nil {
		return err
	}
	return e.commit(ctx, st, contract.StatusRunning)
}

// waveHasGate 波次里是否有人工闸节点。
func (e *Engine) waveHasGate(ids []string) bool {
	for _, id := range ids {
		if n, ok := e.graph.Node(id); ok && n.Kind == KindGate {
			return true
		}
	}
	return false
}

// runNode 执行一个节点：自动跳过 → 输入解析 → 条件（SwitchFlow 路由）→
// 带重试的执行。
func (e *Engine) runNode(ctx context.Context, st *runState, id string) error {
	n, ok := e.graph.Node(id)
	if !ok {
		return errors.Wrapf(ErrUnknownNode, "节点 %s 不在图内", id)
	}
	if skip, reason := e.autoSkip(st, n); skip {
		return e.recordSkipped(ctx, st, n, reason)
	}
	in, err := e.resolveInput(st, n)
	if err != nil {
		return e.abortOrSkip(ctx, st, n, e.nextAttempt(st, n), err)
	}
	if n.When == nil {
		return e.runAttempts(ctx, st, n, in)
	}
	// 条件分支走 core/workflow 的 SwitchFlow（控制流力学组合点）：
	// run / skip / error 三条分支，判定函数只做判定。
	var condErr error
	// workflow v0.12.0 BREAKING：NewSwitch 构造期拒 nil 改为 (flow, error) 双返回
	// （switchFunc 为非 nil 字面量，error 分支不可达但契约必须处理）。
	sw, serr := oekitflow.NewSwitch(func(ctx context.Context) string {
		run, werr := evalWhen(n.When, ctx, in)
		if werr != nil {
			condErr = werr
			return "error"
		}
		if !run {
			return "skip"
		}
		return "run"
	})
	if serr != nil {
		return serr
	}
	// workflow v0.12.0 BREAKING：Case 亦升 (flow, error) 双返回（nil runnable/重复
	// key 构造期报错）——三处分支注册字面量非 nil 且 key 互异，error 不可达，
	// 但契约必须接住（runtime#228 errcheck 门禁）。
	if _, cerr := sw.Case("run", runnableFunc(func(ctx context.Context) error {
		return e.runAttempts(ctx, st, n, in)
	})); cerr != nil {
		return cerr
	}
	if _, cerr := sw.Case("skip", runnableFunc(func(context.Context) error {
		return e.recordSkipped(ctx, st, n, "条件为 false")
	})); cerr != nil {
		return cerr
	}
	if _, cerr := sw.Case("error", runnableFunc(func(context.Context) error {
		return e.abortOrSkip(ctx, st, n, e.nextAttempt(st, n), condErr)
	})); cerr != nil {
		return cerr
	}
	return sw.Run(ctx)
}

// evalWhen 求值节点条件（panic 收编为条件错误）。
func evalWhen(fn ConditionFunc, ctx context.Context, in Input) (run bool, err error) {
	defer errors.RecoverTo(&err)()
	return fn(ctx, in)
}

// callDecision 调人工决策映射（panic 收编为决策错误）。
func callDecision(fn GateDecisionFunc, ctx context.Context, in Input, approved bool, decision []byte) (out Values, err error) {
	defer errors.RecoverTo(&err)()
	return fn(ctx, in, approved, decision)
}

// collectSubOutput 把子流程结果映射成节点输出（panic 收编为节点错误）。
func collectSubOutput(fn func(*Result) Values, res *Result) (out Values, err error) {
	defer errors.RecoverTo(&err)()
	if fn == nil {
		return Values{}, nil
	}
	return fn(res), nil
}

// runAttempts 带重试地执行节点（每次尝试一个尝试号，事件按尝试发）。
func (e *Engine) runAttempts(ctx context.Context, st *runState, n Node, in Input) error {
	// 起跑物化（G①：节点状态写统一过 kernel statemachine 转移表）：
	// created→running 首跑；checkpoint 恢复重入时已是 running 则幂等跳过。
	st.mu.Lock()
	err := st.enterRunningLocked(n.ID)
	st.mu.Unlock()
	if err != nil {
		return err
	}

	maxAttempts := n.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	attempt := e.nextAttempt(st, n)
	var lastErr error
	for try := 1; try <= maxAttempts; try++ {
		if try > 1 {
			attempt = e.nextAttempt(st, n)
		}
		e.emit(ctx, st, EventStepStarted, map[string]any{
			"node_id": n.ID, "kind": string(n.Kind), "attempt": attempt,
			"executor": n.Executor,
		})
		out, ierr := e.invoke(ctx, st, n, in, attempt)
		if ierr == nil {
			if verr := validateValues(out); verr != nil {
				ierr = verr
			} else {
				return e.recordSucceeded(ctx, st, n, attempt, out)
			}
		}
		lastErr = ierr
		if errors.Is(ierr, errGateSuspended) || errors.Is(ierr, errSuspensionFailed) {
			return ierr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return e.abortOrSkip(ctx, st, n, attempt, lastErr)
}

// invoke 调类别专属执行体。panic 收编成节点错误（归因到节点，不让整轮
// 只剩框架的 step 序号）。
func (e *Engine) invoke(ctx context.Context, st *runState, n Node, in Input, attempt int) (out Values, err error) {
	defer errors.RecoverTo(&err)()
	switch n.Kind {
	case KindAgent:
		prompt := ""
		if n.AgentPrompt != nil {
			p, err := n.AgentPrompt(ctx, in)
			if err != nil {
				return nil, err
			}
			prompt = p
		}
		final, err := n.Agent(ctx, prompt)
		if err != nil {
			return nil, err
		}
		return Values{"final": String(final)}, nil
	case KindScript, KindExternal:
		return n.Run(ctx, in)
	case KindGate:
		return nil, e.suspendGate(ctx, st, n, in, attempt)
	case KindSubWorkflow:
		return e.invokeSub(ctx, st, n, in, attempt)
	}
	return nil, errors.Newf("节点 %s 的类别未实现: %s", n.ID, n.Kind)
}

// suspendGate 提交挂起快照并返回内部控制流错误。
func (e *Engine) suspendGate(ctx context.Context, st *runState, n Node, in Input, attempt int) error {
	prompt := n.Gate.Prompt
	if n.Gate.PromptFunc != nil {
		p, err := n.Gate.PromptFunc(ctx, in)
		if err != nil {
			return err
		}
		prompt = p
	}
	token := n.ID + "#" + strconv.Itoa(attempt)
	digest := ""
	if !n.Gate.NoInputBinding {
		d, derr := inputDigest(in)
		if derr != nil {
			return derr
		}
		digest = d.String()
	}
	var deadline int64
	if n.Gate.Timeout > 0 {
		deadline = e.now().Add(n.Gate.Timeout).UnixNano()
	}
	st.mu.Lock()
	st.pendingNode = n.ID
	st.pendingToken = token
	st.pendingTarget = ""
	st.pendingPrompt = prompt
	st.pendingTry = attempt
	st.pendingDigest = digest
	st.pendingDeadline = deadline
	terr := st.transitionNodeLocked(n.ID, contract.StatusWaitingApproval)
	st.mu.Unlock()
	if terr != nil {
		return terr
	}
	e.emit(ctx, st, EventGatePending, map[string]any{
		"node_id": n.ID, "pending_token": token,
		"pending_prompt": prompt, "attempt": attempt,
		"input_digest": digest, "deadline_unix_nano": deadline,
	})
	if err := e.commit(ctx, st, contract.StatusWaitingApproval); err != nil {
		return errors.Append(errSuspensionFailed, err)
	}
	if e.cfg.GateWorkspace != nil {
		if err := e.cfg.GateWorkspace.Suspend(ctx, st.runID, n.ID); err != nil {
			return errors.Append(errSuspensionFailed, err)
		}
	}
	return errGateSuspended
}

// invokeSub 跑子流程。子 Run 的身份是「父 Run / 节点 / 尝试号」：
// 崩溃恢复时尝试号未落库 ⇒ 同一子 Run 续跑；显式重跑会换尝试号 ⇒ 新子 Run。
func (e *Engine) invokeSub(ctx context.Context, st *runState, n Node, in Input, attempt int) (Values, error) {
	subRunID := st.runID + "/" + n.ID + "/" + strconv.Itoa(attempt)
	child, err := New(e.cfg, n.Sub)
	if err != nil {
		return nil, errors.Wrap(err, "子流程执行器装配失败", "node", n.ID)
	}
	res, rerr := child.Run(ctx, subRunID, in.Run.Merge(in.Values))
	if rerr != nil {
		return nil, rerr
	}
	switch res.Status {
	case contract.StatusWaitingApproval:
		st.mu.Lock()
		st.pendingNode = n.ID
		st.pendingToken = res.PendingToken
		st.pendingTarget = subRunID
		st.pendingPrompt = res.PendingPrompt
		st.pendingTry = attempt
		// 自环幂等：父节点已 waiting_approval 时（嵌套内闸 / 子流程内退回
		// 的再次挂起）状态没变，transitionNodeLocked 判幂等不写不报。
		terr := st.transitionNodeLocked(n.ID, contract.StatusWaitingApproval)
		st.mu.Unlock()
		if terr != nil {
			return nil, terr
		}
		e.emit(ctx, st, EventGatePending, map[string]any{
			"node_id": n.ID, "pending_token": res.PendingToken,
			"pending_prompt": res.PendingPrompt, "sub_run_id": subRunID,
		})
		if cerr := e.commit(ctx, st, contract.StatusWaitingApproval); cerr != nil {
			return nil, errors.Append(errSuspensionFailed, cerr)
		}
		return nil, errGateSuspended
	case contract.StatusSucceeded:
		out, oerr := collectSubOutput(n.SubOutput, res)
		if oerr != nil {
			return nil, oerr
		}
		return out, nil
	default:
		return nil, errors.Newf("子流程收口状态为 %s，不是 succeeded", res.Status)
	}
}

// resolveInput 按 Binding 解析节点输入（引用即依赖，读的是已落库/本波次
// 完成的上游输出）。
func (e *Engine) resolveInput(st *runState, n Node) (Input, error) {
	st.mu.Lock()
	root := st.input.Clone()
	outputs := make(map[string]Values, len(n.Inputs))
	for _, b := range n.Inputs {
		if out, ok := st.outputs[b.From.Node]; ok {
			outputs[b.From.Node] = out
		}
	}
	st.mu.Unlock()

	names := make([]string, 0, len(n.Inputs))
	for name := range n.Inputs {
		names = append(names, name)
	}
	sort.Strings(names)
	values := make(Values, len(names))
	for _, name := range names {
		b := n.Inputs[name]
		out, ok := outputs[b.From.Node]
		if !ok {
			if b.Optional {
				continue
			}
			return Input{}, errors.Newf("输入 %s 引用的节点输出缺失: %s.%s", name, b.From.Node, b.From.Field)
		}
		v, ok := out[b.From.Field]
		if !ok {
			if b.Optional {
				continue
			}
			return Input{}, errors.Newf("输入 %s 引用的输出字段缺失: %s.%s", name, b.From.Node, b.From.Field)
		}
		if b.Type != "" && b.Type != TypeJSON && v.Type != b.Type {
			return Input{}, errors.Newf("输入 %s 类型不符: 期望 %s，实际 %s", name, b.Type, v.Type)
		}
		values[name] = v
	}
	return Input{Run: root, Values: values}, nil
}

// autoSkip 上游全部 skipped（且至少有一个上游）⇒ 本节点自动跳过。
// 混依赖（另有一路成功）则照常执行——分支汇聚的语义。
func (e *Engine) autoSkip(st *runState, n Node) (bool, string) {
	deps := e.graph.deps(n.ID)
	if len(deps) == 0 {
		return false, ""
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, dep := range deps {
		status := st.nodeStatus[dep]
		if status == "" && st.doneSet[dep] {
			status = contract.StatusSucceeded
		}
		if status != contract.StatusSkipped {
			return false, ""
		}
	}
	return true, "所有上游节点均被跳过"
}

// nextAttempt 下一个尝试号（从 1 起，持久化在快照里）。
func (e *Engine) nextAttempt(st *runState, n Node) int {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.attempts[n.ID]++
	return st.attempts[n.ID]
}

// recordSucceeded 记录节点成功。
func (e *Engine) recordSucceeded(ctx context.Context, st *runState, n Node, attempt int, out Values) error {
	st.mu.Lock()
	st.outputs[n.ID] = out.Clone()
	terr := st.transitionNodeLocked(n.ID, contract.StatusSucceeded)
	if terr != nil {
		st.mu.Unlock()
		return terr
	}
	st.attempts[n.ID] = attempt
	delete(st.errs, n.ID)
	st.markDone(n.ID)
	st.mu.Unlock()
	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": n.ID, "kind": string(n.Kind),
		"status": contract.StatusSucceeded, "attempt": attempt,
		"executor": n.Executor,
	})
	return nil
}

// recordSkipped 记录节点跳过（条件不成立 / 上游全跳过）。
func (e *Engine) recordSkipped(ctx context.Context, st *runState, n Node, reason string) error {
	st.mu.Lock()
	delete(st.outputs, n.ID)
	terr := st.transitionNodeLocked(n.ID, contract.StatusSkipped)
	if terr != nil {
		st.mu.Unlock()
		return terr
	}
	st.markDone(n.ID)
	st.mu.Unlock()
	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": n.ID, "kind": string(n.Kind),
		"status": contract.StatusSkipped, "reason": reason,
		"executor": n.Executor,
	})
	return nil
}

// abortOrSkip 按节点策略处置失败：skip 返回 nil（继续流程），abort 返回
// 可判定的失败错误（错误链里保留原因与节点身份）。
func (e *Engine) abortOrSkip(ctx context.Context, st *runState, n Node, attempt int, cause error) error {
	skip, err := e.recordNodeFailure(ctx, st, n, attempt, cause)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	return errors.Append(ErrNodeFailed,
		errors.Wrap(cause, "节点执行失败", "node", n.ID, "attempt", attempt))
}

// recordNodeFailure 记录节点失败并返回是否按 skip 策略收口。
//
// 失败处置判据单源 kernel sop.DecideFailure（#656 三节 F）：本地
// ErrorPolicy 词表与 sop.FailurePolicy 同词（abort/skip，字面量对译），
// 在重试额度用尽的时刻把「按策略收口」的裁决交给词表主人。语义分歧
// （有意保留，godoc 记录）：workflow 执行器对**任何策略**都先重试满
// MaxAttempts 额度再收口，sop 的 FailRetry 才重试——收编的是处置判据
// 与词表，不是重试触发判据（后者是本引擎的执行器力学）。
func (e *Engine) recordNodeFailure(ctx context.Context, st *runState, n Node, attempt int, cause error) (bool, error) {
	decision, derr := sop.DecideFailure(sop.Step{
		ID:            sop.StepID(n.ID),
		FailurePolicy: sop.FailurePolicy(n.OnError), // 词表对译：abort/skip 同字面量
		MaxAttempts:   attempt,                      // 额度已在 runAttempts 用尽（attemptsUsed=已用次数）
	}, attempt)
	if derr != nil {
		// 策略词表已在 validateNode 挡住（abort/skip），这里防御：判据失败
		// 保守回落 abort（与 sop 策略零值口径一致），不静默吞。
		decision = sop.FailureDecision{Action: sop.ActionAbort, Reason: "判据失败保守回落 abort"}
	}
	skip := decision.Action == sop.ActionSkip

	st.mu.Lock()
	st.attempts[n.ID] = attempt
	st.errs[n.ID] = cause.Error()
	delete(st.outputs, n.ID)
	status := contract.StatusFailed
	if skip {
		status = contract.StatusSkipped
		st.markDone(n.ID)
	}
	terr := st.transitionNodeLocked(n.ID, status)
	st.mu.Unlock()
	if terr != nil {
		return skip, terr
	}

	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": n.ID, "kind": string(n.Kind),
		"status": status, "attempt": attempt, "error": cause.Error(),
		"executor": n.Executor,
	})
	return skip, nil
}
