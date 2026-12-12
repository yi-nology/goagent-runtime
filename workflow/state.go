package workflow

import (
	"context"
	"strconv"
	"strings"
	"sync"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/statemachine"
)

// 快照 Fields 的键。内核不解释这些键（编排语义字段定死、领域字段走开放键），
// 本包是这些键的唯一写入者；宿主自己的键原样保留（见 buildFields）。
const (
	fieldInput           = "input"
	fieldDefinitionID    = "definition_id"
	fieldVersionID       = "version_id"
	fieldVersionDigest   = "version_digest"
	fieldPendingNode     = "pending_node"
	fieldPendingToken    = "pending_token"
	fieldPendingTarget   = "pending_target"
	fieldPendingPrompt   = "pending_prompt"
	fieldPendingTry      = "pending_attempt"
	fieldPendingDigest   = "pending_digest"
	fieldPendingDeadline = "pending_deadline"

	prefixOutput    = "output."
	prefixNodeState = "node_status."
	prefixAttempt   = "attempt."
	prefixError     = "error."
	prefixDecision  = "gate_decision."
	prefixReturnTo  = "gate_return_to."
)

// isEngineField 报告快照字段是否归本包所有（commit 时由状态重新生成，
// 不从原快照透传——透传会让「清除节点输出/状态」变成沉默失败）。
func isEngineField(key string) bool {
	if key == fieldInput || key == fieldDefinitionID || key == fieldVersionID ||
		key == fieldVersionDigest || key == fieldPendingNode || key == fieldPendingToken ||
		key == fieldPendingTarget || key == fieldPendingPrompt || key == fieldPendingTry ||
		key == fieldPendingDigest || key == fieldPendingDeadline {
		return true
	}
	for _, p := range []string{prefixOutput, prefixNodeState, prefixAttempt, prefixError, prefixDecision, prefixReturnTo} {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// runState 一次 Run/Resume 的局部状态。
//
// 为什么是局部而不是 Engine 的字段：Engine 可复用、可并发执行不同 runID；
// 可变状态挂在 Engine 上会让两次执行互相串扰（与 agentloop.runState 同款
// 取舍）。同一 runID 的并发由 kernel 的 StoreCAS 单调判据裁决。
//
// 并发规则：全部**可变**字段由 mu 保护，锁外只走本文件的锁保护读面
// （pending / statusValue / inputValue / statusView / snapshotForPlan）——
// 声明与实现必须一致（issue #128）：锁外直接读字段就是违背本规则。
// 节点执行体（宿主注入的 Run/Agent）**不得**持锁调用——输入解析与结果记录
// 之间是裸执行窗口。
//
// runID 是身份锚点：构造后不再变（不参与并发写），可无锁读。
type runState struct {
	mu sync.Mutex

	runID   string
	seq     uint64
	status  string
	done    []string
	doneSet map[string]bool
	// extra 宿主的开放字段（本包不解释、原样透传）。
	extra map[string]string

	input Values
	// definitionID / versionID / versionDigest 运行绑定的工作流版本身份
	//（sop.Version；空 = 旧快照，首次续跑时补绑）。
	definitionID  string
	versionID     string
	versionDigest string
	outputs       map[string]Values
	nodeStatus    map[string]string
	attempts      map[string]int
	errs          map[string]string
	decisions     map[string]string // gate_decision.<node>：base64 原始决策载荷
	returns       map[string]string // gate_return_to.<node>：退回目标节点

	pendingNode     string
	pendingToken    string
	pendingTarget   string // 子流程挂起时指向子 Run
	pendingPrompt   string
	pendingTry      int
	pendingDigest   string // 挂起时输入摘要（审批绑定输入版本）
	pendingDeadline int64  // 决策时限（unix nano；0 = 不限）

	// pendings Joint 模式的事件累计面（随快照原子落库）。
	pendings   []eventbus.Event
	emitFailed int
}

// newRunState 首次执行的初始状态（尚未落库）。
func newRunState(runID string, input Values) *runState {
	if input == nil {
		input = Values{}
	}
	return &runState{
		runID:      runID,
		status:     contract.StatusCreated,
		doneSet:    map[string]bool{},
		extra:      map[string]string{},
		input:      input.Clone(),
		outputs:    map[string]Values{},
		nodeStatus: map[string]string{},
		attempts:   map[string]int{},
		errs:       map[string]string{},
		decisions:  map[string]string{},
		returns:    map[string]string{},
	}
}

// loadState 读快照并还原状态。exists=false 表示该 run 从未执行过。
//
// 反序列化失败一律 fail-closed：快照里出现非法 JSON 意味着数据被外部
// 篡改或实现漂移，猜一个「差不多」的值只会把错误推到更晚（ADR-0004）。
func (e *Engine) loadState(ctx context.Context, runID string) (*runState, bool, error) {
	snap, err := e.cfg.Store.Load(ctx, runID)
	if err != nil {
		if errors.Is(err, checkpoint.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, errors.Wrap(err, "读取工作流快照失败", "run_id", runID)
	}
	st := &runState{
		runID:      runID,
		seq:        snap.Seq,
		status:     snap.Status,
		doneSet:    map[string]bool{},
		extra:      map[string]string{},
		outputs:    map[string]Values{},
		nodeStatus: map[string]string{},
		attempts:   map[string]int{},
		errs:       map[string]string{},
		decisions:  map[string]string{},
		returns:    map[string]string{},
	}
	for _, id := range snap.Done {
		if id == "" || st.doneSet[id] {
			continue
		}
		st.doneSet[id] = true
		st.done = append(st.done, id)
	}
	for key, val := range snap.Fields {
		switch {
		case key == fieldInput:
			in, perr := unmarshalValues([]byte(val))
			if perr != nil {
				return nil, false, errors.Wrap(perr, "快照输入反序列化失败", "run_id", runID)
			}
			st.input = in
		case key == fieldDefinitionID:
			st.definitionID = val
		case key == fieldVersionID:
			st.versionID = val
		case key == fieldVersionDigest:
			st.versionDigest = val
		case key == fieldPendingNode:
			st.pendingNode = val
		case key == fieldPendingToken:
			st.pendingToken = val
		case key == fieldPendingTarget:
			st.pendingTarget = val
		case key == fieldPendingPrompt:
			st.pendingPrompt = val
		case key == fieldPendingTry:
			n, perr := strconv.Atoi(val)
			if perr != nil {
				return nil, false, errors.Wrap(perr, "快照挂起尝试号非法", "run_id", runID)
			}
			st.pendingTry = n
		case key == fieldPendingDigest:
			st.pendingDigest = val
		case key == fieldPendingDeadline:
			n, perr := strconv.ParseInt(val, 10, 64)
			if perr != nil {
				return nil, false, errors.Wrap(perr, "快照决策时限非法", "run_id", runID)
			}
			st.pendingDeadline = n
		case strings.HasPrefix(key, prefixOutput):
			out, perr := unmarshalValues([]byte(val))
			if perr != nil {
				return nil, false, errors.Wrap(perr, "快照节点输出反序列化失败", "run_id", runID, "node", strings.TrimPrefix(key, prefixOutput))
			}
			st.outputs[strings.TrimPrefix(key, prefixOutput)] = out
		case strings.HasPrefix(key, prefixNodeState):
			st.nodeStatus[strings.TrimPrefix(key, prefixNodeState)] = val
		case strings.HasPrefix(key, prefixAttempt):
			n, perr := strconv.Atoi(val)
			if perr != nil {
				return nil, false, errors.Wrap(perr, "快照尝试号非法", "run_id", runID, "node", strings.TrimPrefix(key, prefixAttempt))
			}
			st.attempts[strings.TrimPrefix(key, prefixAttempt)] = n
		case strings.HasPrefix(key, prefixError):
			st.errs[strings.TrimPrefix(key, prefixError)] = val
		case strings.HasPrefix(key, prefixDecision):
			st.decisions[strings.TrimPrefix(key, prefixDecision)] = val
		case strings.HasPrefix(key, prefixReturnTo):
			st.returns[strings.TrimPrefix(key, prefixReturnTo)] = val
		default:
			st.extra[key] = val
		}
	}
	if st.input == nil {
		st.input = Values{}
	}
	return st, true, nil
}

// snapshotForPlan 供 checkpoint.BuildPlan 使用的视图（只读 Done/Status）。
//
// 锁保护：Done/Status 是可变字段，锁外读它们就是违背 runState 的并发规则
// （issue #128：声明说「全部可变字段由 mu 保护」，实现必须一致）。
func (st *runState) snapshotForPlan() checkpoint.Snapshot {
	st.mu.Lock()
	defer st.mu.Unlock()
	return checkpoint.Snapshot{RunID: st.runID, Status: st.status, Done: append([]string(nil), st.done...)}
}

// pendingAnchor 挂起锚点的一份快照（锁保护的一次性读取）。
//
// 为什么打包成一个结构：判据（状态/令牌/节点/子流程目标）必须看到**同一
// 时刻**的一致组合——逐字段各读一次会拼出「一半新一半旧」的锚点（假挂起、
// 假令牌），而假令牌会让 fail-closed 的决策闸放行陈旧决策。
type pendingAnchor struct {
	node     string
	token    string
	target   string
	prompt   string
	digest   string
	try      int
	deadline int64
}

// pending 读挂起锚点（锁保护）。
func (st *runState) pending() pendingAnchor {
	st.mu.Lock()
	defer st.mu.Unlock()
	return pendingAnchor{
		node:     st.pendingNode,
		token:    st.pendingToken,
		target:   st.pendingTarget,
		prompt:   st.pendingPrompt,
		digest:   st.pendingDigest,
		try:      st.pendingTry,
		deadline: st.pendingDeadline,
	}
}

// statusValue 读运行状态（锁保护）。
func (st *runState) statusValue() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.status
}

// inputValue 读根输入的一份拷贝（锁保护）。
func (st *runState) inputValue() Values {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.input.Clone()
}

// statusView 状态读面的一份快照（锁保护的一次性读取）。
type statusView struct {
	runID      string
	seq        uint64
	status     string
	done       []string
	pending    pendingAnchor
	definition string
	version    string
}

// statusView 读状态读面（锁保护）。
func (st *runState) statusView() statusView {
	st.mu.Lock()
	defer st.mu.Unlock()
	return statusView{
		runID:  st.runID,
		seq:    st.seq,
		status: st.status,
		done:   append([]string(nil), st.done...),
		pending: pendingAnchor{
			node:     st.pendingNode,
			token:    st.pendingToken,
			target:   st.pendingTarget,
			prompt:   st.pendingPrompt,
			digest:   st.pendingDigest,
			try:      st.pendingTry,
			deadline: st.pendingDeadline,
		},
		definition: st.definitionID,
		version:    st.versionID,
	}
}

// markDone 把节点记入完成集（调用方须持锁）。
func (st *runState) markDone(id string) {
	if st.doneSet[id] {
		return
	}
	st.doneSet[id] = true
	st.done = append(st.done, id)
}

// removeDone 把节点移出完成集（调用方须持锁）。
func (st *runState) removeDone(id string) {
	if !st.doneSet[id] {
		return
	}
	delete(st.doneSet, id)
	out := st.done[:0]
	for _, keep := range st.done {
		if keep != id {
			out = append(out, keep)
		}
	}
	st.done = out
}

// clearPending 清除挂起锚点（调用方须持锁）。
func (st *runState) clearPending() {
	st.pendingNode = ""
	st.pendingToken = ""
	st.pendingTarget = ""
	st.pendingPrompt = ""
	st.pendingTry = 0
	st.pendingDigest = ""
	st.pendingDeadline = 0
}

// clearNodeProgress 清除节点的输出/状态/错误（重跑前调用；调用方须持锁）。
// 尝试号与决策留痕**不清**：尝试号参与挂起令牌（陈旧决策拒绝的锚点）。
func (st *runState) clearNodeProgress(id string) {
	delete(st.outputs, id)
	delete(st.nodeStatus, id)
	delete(st.errs, id)
}

// buildFields 由状态生成完整快照字段；宿主的开放字段原样保留。
//
// 调用方须持锁（读的是全部可变字段）。
func (st *runState) buildFields() (map[string]string, error) {
	fields := make(map[string]string, len(st.extra)+len(st.outputs)*3+8)
	for k, v := range st.extra {
		if !isEngineField(k) {
			fields[k] = v
		}
	}
	rawInput, err := marshalValues(st.input)
	if err != nil {
		return nil, err
	}
	fields[fieldInput] = string(rawInput)
	if st.definitionID != "" || st.versionID != "" {
		fields[fieldDefinitionID] = st.definitionID
		fields[fieldVersionID] = st.versionID
		fields[fieldVersionDigest] = st.versionDigest
	}
	for id, out := range st.outputs {
		raw, merr := marshalValues(out)
		if merr != nil {
			return nil, errors.Wrap(merr, "节点输出序列化失败", "node", id)
		}
		fields[prefixOutput+id] = string(raw)
	}
	for id, status := range st.nodeStatus {
		fields[prefixNodeState+id] = status
	}
	for id, attempt := range st.attempts {
		fields[prefixAttempt+id] = strconv.Itoa(attempt)
	}
	for id, msg := range st.errs {
		fields[prefixError+id] = msg
	}
	for id, decision := range st.decisions {
		fields[prefixDecision+id] = decision
	}
	for id, target := range st.returns {
		fields[prefixReturnTo+id] = target
	}
	if st.pendingNode != "" || st.pendingToken != "" || st.pendingTarget != "" {
		fields[fieldPendingNode] = st.pendingNode
		fields[fieldPendingToken] = st.pendingToken
		fields[fieldPendingTarget] = st.pendingTarget
		fields[fieldPendingPrompt] = st.pendingPrompt
		fields[fieldPendingTry] = strconv.Itoa(st.pendingTry)
		fields[fieldPendingDigest] = st.pendingDigest
		fields[fieldPendingDeadline] = strconv.FormatInt(st.pendingDeadline, 10)
	}
	return fields, nil
}

// commit 落一次进度快照（序号严格递增）。
//
// Joint 模式：事件行随快照单事务落库（ADR-0008），成功后再广播；失败整批
// 作废（重试形态是重跑该波次，不是把两批事件混进同一笔快照）。
// 非 Joint：事件已在 emit 时即时发出，这里只提交快照。
func (e *Engine) commit(ctx context.Context, st *runState, status string) error {
	st.mu.Lock()
	st.status = status
	fields, err := st.buildFields()
	if err != nil {
		st.mu.Unlock()
		return errors.Wrap(err, "构建快照字段失败", "run_id", st.runID)
	}
	st.seq++
	snap := checkpoint.Snapshot{
		RunID:  st.runID,
		Seq:    st.seq,
		Status: status,
		Done:   append([]string(nil), st.done...),
		Fields: fields,
	}
	events := st.pendings
	st.pendings = nil
	bus := e.cfg.Bus
	joint := e.cfg.Joint
	st.mu.Unlock()

	if joint != nil {
		if cerr := joint.CommitWithEvents(ctx, snap, events); cerr != nil {
			return errors.Wrap(cerr, "工作流快照与事件联合提交失败", "run_id", st.runID, "status", status)
		}
		if bus != nil {
			for _, ev := range events {
				bus.Broadcast(ev)
			}
		}
		return nil
	}
	if cerr := e.committer.Commit(ctx, snap); cerr != nil {
		return errors.Wrap(cerr, "工作流进度快照落库失败", "run_id", st.runID, "status", status)
	}
	return nil
}

// transitionNodeLocked 节点状态写统一过 kernel statemachine 转移表
// （kernel#678/#656-K G① 收编——此前 9 个写点全部直写不过转移表）。
// absent = created（节点未起跑即第一次写）。
//
// 非法转移 fail loud：MustTransition **不 panic**（kernel#694 口径——返回
// error，不接返回值会静默吞掉非法迁移）。这里接住返回值并带上节点身份
// 上抛——这是引擎自身的序列 bug，不是业务错误；静默写会把状态面写脏，
// 违背「状态只按迁移表走」判据（INVARIANTS state-transition）。不在锁内
// panic：panic 会跳过调用方的 Unlock，死锁比响亮失败更糟。
//
// 自环幂等（from==to）：节点状态没变（子流程再挂起、checkpoint 恢复重入
// 等）不写、不判——转移表无自环边，但「没变」不是迁移（runtime#228）。
//
// 调用方必须已持有 st.mu（所有既有写点都在锁内）。
func (st *runState) transitionNodeLocked(id string, to string) error {
	from := statemachine.StepStatus(st.nodeStatus[id])
	if from == "" {
		from = statemachine.StatusCreated
	}
	if string(from) == to {
		return nil
	}
	if err := statemachine.MustTransition(from, statemachine.StepStatus(to)); err != nil {
		return errors.Wrap(err, "非法节点状态迁移（引擎序列 bug）", "node", id, "from", string(from), "to", to)
	}
	st.nodeStatus[id] = to
	return nil
}

// enterRunningLocked 起跑物化：created→running（首跑）或 approved→running
// （闸批准后的恢复推进）。已在 running 的恢复重入（checkpoint 恢复后重跑）
// 是幂等读态——不写（自环由 transitionNodeLocked 统一判幂等）。
//
// 调用方必须已持有 st.mu。
func (st *runState) enterRunningLocked(id string) error {
	return st.transitionNodeLocked(id, contract.StatusRunning)
}
