// gate.go —— 工作流 Human Gate 持久化挂起、决策时限物化、审批恢复、退回指定节点与子流程转发。
package workflow

import (
	"context"
	"encoding/base64"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
)

// pendingExpired 挂起中的本层人工闸是否已过决策时限（只读，不物化）。
func (e *Engine) pendingExpired(st *runState) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.status != contract.StatusWaitingApproval || st.pendingTarget != "" ||
		st.pendingDeadline == 0 {
		return false
	}
	return e.now().UnixNano() > st.pendingDeadline
}

// subPendingExpired 子流程内的闸是否已过决策时限（只读；转发查询子执行器）。
func (e *Engine) subPendingExpired(ctx context.Context, st *runState) bool {
	expired, err := e.subExpired(ctx, st)
	return err == nil && expired
}

// subExpired 查询子流程挂起是否超时；非子流程挂起返回 false。
func (e *Engine) subExpired(ctx context.Context, st *runState) (bool, error) {
	st.mu.Lock()
	target, nodeID := st.pendingTarget, st.pendingNode
	st.mu.Unlock()
	if target == "" {
		return false, nil
	}
	n, ok := e.graph.Node(nodeID)
	if !ok || n.Kind != KindSubWorkflow || n.Sub == nil {
		return false, nil
	}
	child, err := New(e.cfg, n.Sub)
	if err != nil {
		return false, errors.Wrap(err, "子流程执行器装配失败", "node", nodeID)
	}
	cs, err := child.Status(ctx, target)
	if err != nil {
		return false, err
	}
	return cs.Expired, nil
}

// expireIfNeeded 物化本层人工闸的超时：节点转 expired、运行落 failed。
//
// 只在 Run/Resume 入口调用（Status/Plan 是纯读面，不改状态）。子流程内的
// 闸不在这里物化——它由子执行器在自己的 Resume 上判（父级只转发决策）。
func (e *Engine) expireIfNeeded(ctx context.Context, st *runState) (bool, error) {
	st.mu.Lock()
	need := st.status == contract.StatusWaitingApproval && st.pendingTarget == "" &&
		st.pendingDeadline > 0 && e.now().UnixNano() > st.pendingDeadline
	nodeID := st.pendingNode
	st.mu.Unlock()
	if !need {
		return false, nil
	}
	n, ok := e.graph.Node(nodeID)
	if !ok || n.Kind != KindGate {
		return false, errors.Newf("挂起节点 %s 不是当前图内的人工闸节点（快照与图不一致）", nodeID)
	}
	st.mu.Lock()
	// 二次确认：并发的决策可能已先提交（状态/令牌/时限都已变）。
	if st.status != contract.StatusWaitingApproval || st.pendingTarget != "" ||
		st.pendingNode != nodeID || st.pendingDeadline == 0 ||
		e.now().UnixNano() <= st.pendingDeadline {
		st.mu.Unlock()
		return false, nil
	}
	if terr := st.transitionNodeLocked(nodeID, contract.StatusExpired); terr != nil {
		st.mu.Unlock()
		return false, terr
	}
	st.errs[nodeID] = "人工决策超时"
	st.clearPending()
	st.mu.Unlock()
	e.emit(ctx, st, EventGateExpired, map[string]any{
		"node_id": nodeID, "status": contract.StatusExpired,
	})
	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": nodeID, "kind": string(KindGate),
		"status": contract.StatusExpired, "error": "人工决策超时",
	})
	e.emit(ctx, st, EventRunFinished, map[string]any{
		"status": contract.StatusFailed, "error": "人工决策超时",
	})
	if err := e.commit(ctx, st, contract.StatusFailed); err != nil {
		return false, err
	}
	return true, nil
}

// loadAwaitingDecision Resume 与 ReturnTo 共享的前置校验：回灌序号 → 读快照 →
// 校验版本绑定 → 物化时限 → 核验 waiting_approval / token / pendingNode →
// 重建工作区（GateWorkspace.Reattach）。
//
// 过期物化时返回 (nil, pendingAnchor{}, res, ErrGateExpired)，调用方透传结果。
func (e *Engine) loadAwaitingDecision(ctx context.Context, runID, token string) (*runState, pendingAnchor, *Result, error) {
	if err := e.committer.SeedFromStore(ctx, runID); err != nil {
		return nil, pendingAnchor{}, nil, errors.Wrap(err, "回灌快照序号基线失败", "run_id", runID)
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil {
		return nil, pendingAnchor{}, nil, err
	}
	if !exists {
		return nil, pendingAnchor{}, nil, errors.Newf("工作流 %s 还没有快照，没有可落的决策", runID)
	}
	if verr := e.bindVersion(st); verr != nil {
		return nil, pendingAnchor{}, nil, verr
	}
	if expired, eerr := e.expireIfNeeded(ctx, st); eerr != nil {
		return nil, pendingAnchor{}, nil, eerr
	} else if expired {
		return nil, pendingAnchor{}, e.resultFromState(st),
			errors.Wrap(ErrGateExpired, "挂起超过决策时限，决策不再接受", "run_id", runID)
	}
	status := st.statusValue()
	if status != contract.StatusWaitingApproval {
		return nil, pendingAnchor{}, nil, errors.Wrapf(ErrNotAwaiting, "当前状态 %q 不是等待决策", status)
	}
	p := st.pending()
	if token == "" || p.token != token {
		return nil, pendingAnchor{}, nil, errors.Wrap(ErrStaleDecision, "决策令牌与当前挂起不匹配", "run_id", runID)
	}
	if p.node == "" {
		return nil, pendingAnchor{}, nil, errors.Wrap(ErrNotAwaiting, "快照标记等待决策但没有挂起节点（数据不一致）", "run_id", runID)
	}
	if e.cfg.GateWorkspace != nil {
		if err := e.cfg.GateWorkspace.Reattach(ctx, runID, p.node); err != nil {
			return nil, pendingAnchor{}, nil, errors.Wrap(err, "人工闸工作区重建失败（决策未落，可重试）", "run_id", runID)
		}
	}
	return st, p, nil, nil
}

// Resume 落一次人工决策并推进挂起中的工作流。
//
// token 必须精确匹配快照里的 pending_token（陈旧或重复决策一律 ErrStaleDecision）；
// approved 是宿主的判决，decision 是宿主提交的原始载荷（会落进快照供审计）。
// 子流程内的人工闸由本方法转发，宿主不需要知道内部 runID。
func (e *Engine) Resume(ctx context.Context, runID, token string, approved bool, decision []byte) (*Result, error) {
	if runID == "" {
		return nil, ErrRunIDRequired
	}
	st, p, earlyRes, err := e.loadAwaitingDecision(ctx, runID, token)
	if err != nil {
		return earlyRes, err
	}
	if p.target != "" {
		return e.resumeSub(ctx, st, approved, decision)
	}
	return e.resumeGate(ctx, st, approved, decision)
}

// ReturnTo 落一次「退回指定节点」决策：清挂起 → 把 target 从完成集移除 →
// 按 kernel 的依赖可信边界重算计划，target 及其下游级联重跑。
//
// 退回是**拒绝当前方案并从更早的节点重来**，不是批准：不做输入摘要绑定
// （旧输入不会被当成已批准的事实）。子流程内的闸按子图节点 ID 转发。
func (e *Engine) ReturnTo(ctx context.Context, runID, token, targetNode string, decision []byte) (*Result, error) {
	if runID == "" {
		return nil, ErrRunIDRequired
	}
	if targetNode == "" {
		return nil, errors.Wrap(ErrUnknownNode, "退回目标节点为空")
	}
	st, p, earlyRes, err := e.loadAwaitingDecision(ctx, runID, token)
	if err != nil {
		return earlyRes, err
	}
	n, ok := e.graph.Node(p.node)
	if !ok {
		return nil, errors.Wrapf(ErrUnknownNode, "挂起节点 %s 不在当前图内（图换过？）", p.node)
	}
	if n.Kind == KindSubWorkflow {
		if n.Sub == nil || p.target == "" {
			return nil, errors.Newf("挂起节点 %s 的子流程锚点不完整（快照与图不一致）", n.ID)
		}
		return e.returnToSub(ctx, st, n, targetNode, decision)
	}
	if n.Kind != KindGate || n.Gate == nil {
		return nil, errors.Newf("挂起节点 %s 不是人工闸节点（快照与图不一致）", n.ID)
	}
	if _, ok := e.graph.Node(targetNode); !ok {
		return nil, errors.Wrapf(ErrUnknownNode, "退回目标节点 %s 不在图内", targetNode)
	}

	st.mu.Lock()
	if len(decision) > 0 {
		st.decisions[n.ID] = encodeDecision(decision)
	}
	st.returns[n.ID] = targetNode
	st.removeDone(targetNode)
	st.clearNodeProgress(targetNode)
	terr := st.transitionNodeLocked(n.ID, contract.StatusRejected)
	st.clearPending()
	st.mu.Unlock()
	if terr != nil {
		return nil, terr
	}
	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": n.ID, "kind": string(n.Kind),
		"status": contract.StatusRejected, "return_to": targetNode, "decided": true,
	})
	if cerr := e.commit(ctx, st, contract.StatusRunning); cerr != nil {
		return nil, cerr
	}
	return e.continueAfterDecision(ctx, st)
}

// resumeGate 落本层人工闸的决策。
func (e *Engine) resumeGate(ctx context.Context, st *runState, approved bool, decision []byte) (*Result, error) {
	p := st.pending()
	n, ok := e.graph.Node(p.node)
	if !ok {
		return nil, errors.Wrapf(ErrUnknownNode, "挂起节点 %s 不在当前图内（图换过？）", p.node)
	}
	if n.Kind != KindGate || n.Gate == nil {
		return nil, errors.Newf("挂起节点 %s 不是人工闸节点（快照与图不一致）", n.ID)
	}
	if len(decision) > 0 {
		// 决策载荷先留痕：即使映射/校验失败，审计面也能看到宿主提交了什么。
		st.mu.Lock()
		st.decisions[n.ID] = encodeDecision(decision)
		st.mu.Unlock()
	}
	in, err := e.resolveInput(st, n)
	if err != nil {
		return e.finishFailedNode(ctx, st, n, p.try, err)
	}
	// 审批绑定输入版本：批准时重算摘要，挂起期间输入变了就拒绝恢复。
	// 拒绝/退回不受此限（它们不把旧输入当成已批准的事实）。
	if approved && !n.Gate.NoInputBinding && p.digest != "" {
		digest, derr := inputDigest(in)
		if derr != nil {
			return nil, derr
		}
		expected, perr := artifact.ParseDigest(p.digest)
		if perr != nil {
			return nil, errors.Wrap(perr, "挂起快照的输入摘要非法（数据不一致）", "run_id", st.runID, "node", n.ID)
		}
		if !expected.Equal(digest) {
			return e.resultFromState(st), errors.Wrap(ErrGateInputChanged,
				"输入摘要与挂起时不一致；请重新审批，或显式拒绝/退回", "run_id", st.runID, "node", n.ID)
		}
	}
	var out Values
	var cause error
	if n.Gate.OnDecision != nil {
		out, cause = callDecision(n.Gate.OnDecision, ctx, in, approved, decision)
	} else if approved {
		out = Values{}
	} else {
		cause = errors.New("人工决策拒绝")
	}
	if cause == nil {
		cause = validateValues(out)
	}
	if cause != nil {
		return e.finishFailedNode(ctx, st, n, p.try, cause)
	}
	if serr := e.finishSucceededNode(ctx, st, n, p.try, out, decision); serr != nil {
		return nil, serr
	}
	// 决策先落库再跑后续节点：崩溃窗口最多丢失「决策之后的推进」，
	// 不会把已经收下的人工决策退回挂起态。
	if cerr := e.commit(ctx, st, contract.StatusRunning); cerr != nil {
		return nil, cerr
	}
	return e.continueAfterDecision(ctx, st)
}

// resumeSub 把决策转发给子流程，并按子流程结果收口父节点。
func (e *Engine) resumeSub(ctx context.Context, st *runState, approved bool, decision []byte) (*Result, error) {
	p := st.pending()
	n, ok := e.graph.Node(p.node)
	if !ok || n.Kind != KindSubWorkflow || n.Sub == nil {
		return nil, errors.Newf("挂起节点 %s 不是可转发的子流程节点（快照与图不一致）", p.node)
	}
	child, err := New(e.cfg, n.Sub)
	if err != nil {
		return nil, errors.Wrap(err, "子流程执行器装配失败", "node", n.ID)
	}
	res, rerr := child.Resume(ctx, p.target, p.token, approved, decision)
	if rerr != nil && (errors.Is(rerr, ErrNotAwaiting) || errors.Is(rerr, ErrStaleDecision)) {
		// 崩溃窗口的合法形态：子流程已经消费了决策（并发到了下一道闸或
		// 已收口），但父快照还没来得及提交新令牌。按子流程**现状**续上：
		// Run 会跳过已完成节点、跑到下一道闸或收口，再把新的挂起锚点交回。
		res, rerr = child.Run(ctx, p.target, nil)
	}
	return e.applySubResult(ctx, st, n, res, rerr, decision)
}

// returnToSub 把「退回指定节点」转发给子流程（target 按子图节点 ID 解释）。
func (e *Engine) returnToSub(ctx context.Context, st *runState, n Node, targetNode string, decision []byte) (*Result, error) {
	child, err := New(e.cfg, n.Sub)
	if err != nil {
		return nil, errors.Wrap(err, "子流程执行器装配失败", "node", n.ID)
	}
	p := st.pending()
	res, rerr := child.ReturnTo(ctx, p.target, p.token, targetNode, decision)
	if rerr != nil && (errors.Is(rerr, ErrNotAwaiting) || errors.Is(rerr, ErrStaleDecision)) {
		res, rerr = child.Run(ctx, p.target, nil)
	}
	return e.applySubResult(ctx, st, n, res, rerr, decision)
}

// applySubResult 把子流程的决策结果收口到父节点（续跑/再挂起/失败三路）。
func (e *Engine) applySubResult(ctx context.Context, st *runState, n Node, res *Result, rerr error, decision []byte) (*Result, error) {
	p := st.pending()
	if rerr != nil {
		if ctx.Err() != nil || errors.Is(rerr, checkpoint.ErrStaleSeq) || errors.Is(rerr, errSuspensionFailed) {
			// 存储/取消不是业务失败：原样上抛，让宿主按可重试处置。
			return nil, rerr
		}
		return e.finishFailedNode(ctx, st, n, p.try, rerr)
	}
	if res.Status == contract.StatusWaitingApproval {
		st.mu.Lock()
		st.pendingToken = res.PendingToken
		st.pendingPrompt = res.PendingPrompt
		// 自环幂等：父节点已 waiting_approval 时（子流程再次挂起）状态没变。
		terr := st.transitionNodeLocked(n.ID, contract.StatusWaitingApproval)
		st.mu.Unlock()
		if terr != nil {
			return nil, terr
		}
		e.emit(ctx, st, EventGatePending, map[string]any{
			"node_id": n.ID, "pending_token": res.PendingToken,
			"pending_prompt": res.PendingPrompt, "sub_run_id": p.target,
		})
		if cerr := e.commit(ctx, st, contract.StatusWaitingApproval); cerr != nil {
			return nil, cerr
		}
		return e.resultFromState(st), nil
	}
	if res.Status != contract.StatusSucceeded {
		return e.finishFailedNode(ctx, st, n, p.try,
			errors.Newf("子流程收口状态为 %s，不是 succeeded", res.Status))
	}
	out, oerr := collectSubOutput(n.SubOutput, res)
	if oerr != nil {
		return e.finishFailedNode(ctx, st, n, p.try, oerr)
	}
	if verr := validateValues(out); verr != nil {
		return e.finishFailedNode(ctx, st, n, p.try, verr)
	}
	if serr := e.finishSucceededNode(ctx, st, n, p.try, out, decision); serr != nil {
		return nil, serr
	}
	if cerr := e.commit(ctx, st, contract.StatusRunning); cerr != nil {
		return nil, cerr
	}
	return e.continueAfterDecision(ctx, st)
}

// continueAfterDecision 决策落库后重算计划并续跑；没有剩余步骤就收口。
func (e *Engine) continueAfterDecision(ctx context.Context, st *runState) (*Result, error) {
	inner := checkpoint.BuildPlan(e.graph.stepDefs(), ptrSnapshot(st.snapshotForPlan()))
	if inner.Blocked() {
		return nil, blockedError(st.runID, inner)
	}
	if len(inner.Run) == 0 {
		e.emit(ctx, st, EventRunFinished, map[string]any{"status": contract.StatusSucceeded})
		if err := e.commit(ctx, st, contract.StatusSucceeded); err != nil {
			return nil, err
		}
		return e.resultFromState(st), nil
	}
	return e.execute(ctx, st, inner)
}

// finishSucceededNode 记录节点成功并清挂起（决策留痕进快照）。
//
// 闸批准 / 子流程收口从 waiting_approval 直达 succeeded 在 kernel 转移表里
// 是非法的（单跳被 faultmatrix「接管方跳过审批」探针钉住，kernel#689/#716）。
// 经 approved 中转保留治理语义：approved→succeeded 是「批准后无剩余执行」
// （决策即完成）的成文边。已是 running 的正常收口走 recordSucceeded，不进这里。
func (e *Engine) finishSucceededNode(ctx context.Context, st *runState, n Node, attempt int, out Values, decision []byte) error {
	st.mu.Lock()
	st.outputs[n.ID] = out.Clone()
	from := st.nodeStatus[n.ID]
	if from == contract.StatusWaitingApproval {
		if terr := st.transitionNodeLocked(n.ID, contract.StatusApproved); terr != nil {
			st.mu.Unlock()
			return terr
		}
	}
	if terr := st.transitionNodeLocked(n.ID, contract.StatusSucceeded); terr != nil {
		st.mu.Unlock()
		return terr
	}
	st.attempts[n.ID] = attempt
	delete(st.errs, n.ID)
	st.markDone(n.ID)
	if len(decision) > 0 {
		st.decisions[n.ID] = encodeDecision(decision)
	}
	st.clearPending()
	st.mu.Unlock()
	e.emit(ctx, st, EventStepFinished, map[string]any{
		"node_id": n.ID, "kind": string(n.Kind), "status": contract.StatusSucceeded,
		"attempt": attempt, "decided": true,
	})
	return nil
}

// finishFailedNode 记录决策失败并按节点策略处置（abort 落 failed 终态；
// skip 记 skipped 后继续）。失败原因进快照与事件，不静默。
func (e *Engine) finishFailedNode(ctx context.Context, st *runState, n Node, attempt int, cause error) (*Result, error) {
	skip, rerr := e.recordNodeFailure(ctx, st, n, attempt, cause)
	if rerr != nil {
		return nil, rerr
	}
	st.mu.Lock()
	st.clearPending()
	st.mu.Unlock()
	if skip {
		if err := e.commit(ctx, st, contract.StatusRunning); err != nil {
			return nil, err
		}
		return e.continueAfterDecision(ctx, st)
	}
	e.emit(ctx, st, EventRunFinished, map[string]any{"status": contract.StatusFailed, "error": cause.Error()})
	if err := e.commit(ctx, st, contract.StatusFailed); err != nil {
		return nil, err
	}
	return e.resultFromState(st), errors.Append(ErrNodeFailed,
		errors.Wrap(cause, "节点执行失败", "node", n.ID, "attempt", attempt))
}

// encodeDecision 决策载荷的落库形态（base64：载荷可能是任意字节）。
func encodeDecision(decision []byte) string {
	return base64.StdEncoding.EncodeToString(decision)
}
