package workflow

import (
	"context"
	"encoding/json"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/sop"

	"github.com/yi-nology/goagent-runtime/internal/eventutil"
)

// 哨兵错误。判定一律走 errors.Is（可被包装链包裹）。
var (
	// ErrBlocked 恢复计划被内核判为阻断（典型：快照已终结但图里还有未完成
	// 节点——换过图/图增长；或快照状态不在词表内）。内核拒绝替宿主决定
	// 是否重开，本包同样不替宿主决定：显式 Reopen/Rerun 才继续。
	ErrBlocked = errors.New("工作流恢复计划被内核判为阻断")
	// ErrTerminal 运行已终结（failed / cancelled / timed_out）。读结果可以，
	// 继续执行要显式 Reopen/Rerun。
	ErrTerminal = errors.New("工作流运行已终结")
	// ErrAwaitingDecision 运行挂起等待人工决策：先 Resume，再谈继续执行。
	ErrAwaitingDecision = errors.New("工作流运行挂起等待人工决策")
	// ErrNotAwaiting 运行不在等待决策状态（没有可落的决策）。
	ErrNotAwaiting = errors.New("工作流运行不在等待人工决策状态")
	// ErrStaleDecision 决策令牌不匹配：陈旧决策（上一轮挂起）或重复决策。
	// 令牌与挂起时的节点尝试号绑定，重跑/再次挂起后旧令牌自然失效。
	ErrStaleDecision = errors.New("人工决策令牌不匹配（陈旧或重复的决策被拒绝）")
	// ErrInputMismatch 恢复时提供的根输入与快照里持久化的输入不一致。
	// 同一 runID 的续跑必须用同一份输入（确定性流程的前提）。
	ErrInputMismatch = errors.New("恢复时提供的输入与快照不一致")
	// ErrUnknownNode 指定的节点不在图内。
	ErrUnknownNode = errors.New("工作流图内没有该节点")
	// ErrNodeFailed 节点执行失败且策略为 abort（错误链里保留原始原因）。
	ErrNodeFailed = errors.New("工作流节点失败")
	// ErrRunIDRequired 运行必须给稳定 ID（快照、幂等键、恢复都按它定位）。
	ErrRunIDRequired = errors.New("工作流运行必须给 runID（空 ID 无法恢复且会互相覆盖）")
	// ErrGateExpired 人工闸的决策时限已过：节点转 expired、运行落 failed，
	// 决策不再接受（显式 Rerun 才会再次挂起）。
	ErrGateExpired = errors.New("人工决策已超时（节点转 expired）")
	// ErrGateInputChanged 批准时发现输入与挂起时不一致（审批绑定输入版本
	// 的负向出口）：拒绝恢复，要求重新审批或显式拒绝/退回。
	ErrGateInputChanged = errors.New("人工闸输入在挂起期间已变化，拒绝按旧审批恢复")
)

// Config 执行器装配面。
type Config struct {
	// Store 进度快照存储（必填；恢复点与变量输出都走这里）。
	Store checkpoint.StoreCAS
	// Emitter 事件发射面；nil 且 Bus 非 nil 时用 Bus 广播。
	Emitter Emitter
	// Bus embedded 形态的默认事件总线（Emitter 为 nil 时生效）。
	Bus *eventbus.Bus
	// Joint 快照+事件联合提交面（可选；PG/SQLite 形态传 storage.JointCommitter）。
	// 非 nil 时事件随快照单事务落库（ADR-0008），提交成功后再广播。
	Joint JointCommitter
	// MaxParallel 单个波次的并行上限（<=0 = 不限）。
	MaxParallel int
	// OnEmitError 事件发射失败的宿主回调；nil = 只计数不回调。
	OnEmitError func(err error)
	// Clock 时钟（人工闸决策时限用）；nil = time.Now。测试注入假时钟，
	// 生产不注入（与 kernel 各租约面的「生产读真钟」同一条纪律）。
	Clock func() time.Time
	// DefinitionID 工作流定义标识；空 = "runtime.workflow"（所有 runtime 图
	// 共用定义名，版本身份由下面两项区分）。
	DefinitionID string
	// VersionID 不可变版本标识；空 = 由图内容派生（sop.Version 摘要）。
	//
	// 宿主需要「同名版本内容变了要显式失败」时显式给 VersionID：同一
	// VersionID + 不同图内容 ⇒ sop.ErrVersionMismatch（在跑实例不受升级影响）。
	VersionID string
	// Artifacts 产物引用接缝（可选；K-03 失效传播）。
	//
	// 非 nil 时 Rerun 在重开前先按产物摘要判失效（`Stale`），失效节点并入
	// 重开集；读取/判定失败 fail-closed。nil = 旧行为不变（无产物判据）。
	Artifacts ArtifactBinder
	// GateWorkspace 人工闸挂起期间的工作区策略（可选；R-03 联调）。
	//
	// 挂起快照提交后调 Suspend，决策落地前调 Reattach；nil = 旧行为不变。
	GateWorkspace GateWorkspace
	// Executor 执行体身份（可选；宿主词形）。非空时注进所有 workflow_*
	// 事件载荷的 executor 键（Trace「谁执行的」锚点）。
	Executor string
	// Machine 执行机身份（可选）。非空时注进 machine 键。
	Machine string
	// SelectionReason 执行体选择原因（可选）。非空时注进 selection_reason 键。
	SelectionReason string
}

// Engine 定步流程执行器。可复用、可并发执行不同 runID。
type Engine struct {
	cfg       Config
	graph     *Graph
	gate      *checkpoint.SeqGate
	committer *checkpoint.Committer
	// sopVersion 图的不可变版本身份（K-01 真实消费）：运行快照绑定
	// Definition/Version/Digest，升级图不得作用到在跑实例。
	sopVersion *sop.Version
}

// New 装配执行器（装配期校验，fail fast）。
func New(cfg Config, graph *Graph) (*Engine, error) {
	if graph == nil {
		return nil, errors.New("工作流执行器缺图（nil Graph = 没有可执行的步骤）")
	}
	if cfg.Store == nil {
		return nil, errors.New("工作流执行器缺快照存储（nil Store = 中断不可恢复）")
	}
	if cfg.Emitter == nil && cfg.Bus != nil {
		cfg.Emitter = eventutil.BusEmitter{Bus: cfg.Bus}
	}
	defID := sop.DefinitionID(cfg.DefinitionID)
	if defID == "" {
		defID = "runtime.workflow"
	}
	sopVersion, err := buildSopVersion(graph, defID, sop.VersionID(cfg.VersionID))
	if err != nil {
		return nil, errors.Wrap(err, "工作流版本身份构建失败")
	}
	e := &Engine{cfg: cfg, graph: graph, gate: checkpoint.NewSeqGate(), sopVersion: sopVersion}
	e.committer = checkpoint.NewCommitter(e.gate, cfg.Store)
	return e, nil
}

// Graph 返回执行器绑定的图。
func (e *Engine) Graph() *Graph { return e.graph }

// VersionRef 返回执行器绑定的不可变版本身份（Definition/Version/Digest）。
func (e *Engine) VersionRef() sop.VersionRef { return e.sopVersion.Ref() }

// bindVersion 校验运行快照绑定的版本身份；旧快照（两项都空）首次续跑时补绑。
//
// 这是 K-01「升级图不影响在跑实例」的落点：同一 VersionID 但图内容变了
// （摘要不符）或换了版本，一律 sop.ErrVersionMismatch——用原版本重判，或
// 显式新开 Run。
func (e *Engine) bindVersion(st *runState) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	def, ver, digest := string(e.sopVersion.Definition()), string(e.sopVersion.ID()), e.sopVersion.Digest()
	if st.definitionID == "" && st.versionID == "" {
		st.definitionID, st.versionID, st.versionDigest = def, ver, digest
		return nil
	}
	if st.definitionID != def || st.versionID != ver {
		return errors.Wrapf(sop.ErrVersionMismatch,
			"运行 %s 绑定 %s@%s，当前执行器 %s@%s",
			st.runID, st.definitionID, st.versionID, def, ver)
	}
	if st.versionDigest != "" && st.versionDigest != digest {
		return errors.Wrapf(sop.ErrVersionMismatch,
			"运行 %s 的版本摘要与当前图不一致（同名版本内容已变）", st.runID)
	}
	return nil
}

// now 读时钟（生产不注入则读真钟）。
func (e *Engine) now() time.Time {
	if e.cfg.Clock != nil {
		return e.cfg.Clock()
	}
	return time.Now()
}

// inputDigest 节点输入的稳定摘要（审批绑定输入版本的锚点）。
//
// 摘要本体走 kernel 的 artifact.Digest（sha256 + 小写十六进制，与
// sideeffect.HashPayload 同一实现）——runtime 不另写一份哈希。
// 形态 = Digest(canonical JSON of {run, values})：Values 的键序由
// encoding/json 排序保证，同一输入必得同一摘要。
func inputDigest(in Input) (artifact.Digest, error) {
	raw, err := json.Marshal(struct {
		Run    Values `json:"run"`
		Values Values `json:"values"`
	}{Run: in.Run, Values: in.Values})
	if err != nil {
		return artifact.Digest{}, errors.Wrap(err, "人工闸输入摘要序列化失败")
	}
	return artifact.NewDigest(raw), nil
}

// Step 一次节点执行的结果（Result.Steps 的成员）。
type Step struct {
	ID      string `json:"id"`
	Label   string `json:"label,omitempty"`
	Kind    Kind   `json:"kind"`
	Status  string `json:"status"`
	Attempt int    `json:"attempt,omitempty"`
	Output  Values `json:"output,omitempty"`
	Error   string `json:"error,omitempty"`
}

// Result 一次运行的读面（成功返回、挂起返回、失败返回都用它）。
type Result struct {
	RunID string `json:"run_id"`
	// Status contract 状态词表（succeeded / failed / waiting_approval /
	// running / interrupted …）。
	Status string `json:"status"`
	// Steps 按图声明顺序排列的节点结果（未执行的节点 Status 为空）。
	Steps []Step `json:"steps"`
	// Outputs 节点 → 输出集合（只含已落库的输出）。
	Outputs map[string]Values `json:"outputs,omitempty"`
	// PendingNode / PendingToken 挂起等决策的锚点（Status=waiting_approval
	// 时有值；Resume 用）。
	PendingNode  string `json:"pending_node,omitempty"`
	PendingToken string `json:"pending_token,omitempty"`
	// PendingPrompt 给决策人看的说明（离线收集决策时用）。
	PendingPrompt string `json:"pending_prompt,omitempty"`
	// EmitFailed 事件发射失败次数（可观测面；快照已提交但事件未送达 =
	// 宿主须自行对账的孤儿事件窗口）。
	EmitFailed int `json:"emit_failed,omitempty"`
}

// Output 取某节点的输出字段。
func (r *Result) Output(node, field string) (Value, bool) {
	if r == nil || r.Outputs == nil {
		return Value{}, false
	}
	out, ok := r.Outputs[node]
	if !ok {
		return Value{}, false
	}
	v, ok := out[field]
	return v, ok
}

// RunStatus 运行状态读数（投影自快照，不另造状态机）。
type RunStatus struct {
	Exists        bool
	Status        string
	Seq           uint64
	Done          []string
	PendingNode   string
	PendingToken  string
	PendingPrompt string
	// Expired 挂起中但决策时限已过（读面事实；物化发生在 Run/Resume）。
	Expired bool
	// DefinitionID / VersionID 运行绑定的工作流版本身份（空 = 旧快照）。
	DefinitionID string
	VersionID    string
}

// Plan 下一步执行计划（确定性：同图 + 同快照 ⇒ 逐字相同的 JSON）。
type Plan struct {
	// Run 本次要执行的节点（依赖拓扑序）。
	Run []string `json:"run"`
	// Skip 已完成且可信的节点（按图顺序）。
	Skip []string `json:"skip"`
	// Waves 把 Run 按依赖分波（同波节点互不依赖，可并行）。
	Waves [][]string `json:"waves"`
	// Blocked 内核拒绝自动决定（见 ErrBlocked）。
	Blocked bool `json:"blocked"`
	// Anomalies 编排图与快照的不一致（内核报告，不裁决）。
	Anomalies []checkpoint.Anomaly `json:"anomalies"`
}

// Status 读运行状态（首次执行前 Exists=false，不是错误）。
func (e *Engine) Status(ctx context.Context, runID string) (RunStatus, error) {
	if runID == "" {
		return RunStatus{}, ErrRunIDRequired
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil || !exists {
		return RunStatus{Exists: exists}, err
	}
	v := st.statusView()
	return RunStatus{
		Exists:        true,
		Status:        v.status,
		Seq:           v.seq,
		Done:          v.done,
		PendingNode:   v.pending.node,
		PendingToken:  v.pending.token,
		PendingPrompt: v.pending.prompt,
		Expired:       e.pendingExpired(st) || e.subPendingExpired(ctx, st),
		DefinitionID:  v.definition,
		VersionID:     v.version,
	}, nil
}

// Plan 计算下一步执行计划。纯读面：不落库、不改状态。
//
// 确定性来自两层：kernel 的 BuildPlan 是纯函数且对同一（图, 快照）给出
// 同一计划；本包的分波也只依赖图的依赖边与 Run 顺序。golden 用例把它钉住。
func (e *Engine) Plan(ctx context.Context, runID string) (Plan, error) {
	if runID == "" {
		return Plan{}, ErrRunIDRequired
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil {
		return Plan{}, err
	}
	var snap *checkpoint.Snapshot
	if exists {
		s := st.snapshotForPlan()
		snap = &s
	}
	inner := checkpoint.BuildPlan(e.graph.stepDefs(), snap)
	out := Plan{
		Run:       normalizeIDs(inner.Run),
		Skip:      normalizeIDs(inner.Skip),
		Waves:     e.waves(inner.Run),
		Blocked:   inner.Blocked(),
		Anomalies: append([]checkpoint.Anomaly(nil), inner.Anomalies...),
	}
	if out.Anomalies == nil {
		out.Anomalies = []checkpoint.Anomaly{}
	}
	return out, nil
}

// normalizeIDs 把 nil 切片规整成空切片：JSON 形态稳定（[] 而不是 null），
// golden 判据才不会因「空与 nil」抖动。
func normalizeIDs(ids []string) []string {
	if ids == nil {
		return []string{}
	}
	return ids
}

// waves 把要执行的节点按依赖分波（同波互不依赖；波内顺序保持图声明序）。
func (e *Engine) waves(ids []string) [][]string {
	if len(ids) == 0 {
		return [][]string{}
	}
	inRun := make(map[string]bool, len(ids))
	for _, id := range ids {
		inRun[id] = true
	}
	memo := make(map[string]int, len(ids))
	var waveOf func(string) int
	waveOf = func(id string) int {
		if w, ok := memo[id]; ok {
			return w
		}
		w := 0
		for _, dep := range e.graph.deps(id) {
			if !inRun[dep] {
				continue
			}
			if dw := waveOf(dep) + 1; dw > w {
				w = dw
			}
		}
		memo[id] = w
		return w
	}
	maxWave := -1
	for _, id := range ids {
		if w := waveOf(id); w > maxWave {
			maxWave = w
		}
	}
	waves := make([][]string, maxWave+1)
	for _, id := range ids {
		w := waveOf(id)
		waves[w] = append(waves[w], id)
	}
	return waves
}

// Run 执行或续跑一次工作流。
//
// runID 是恢复锚点：同一 ID 的多次 Run 共享快照；进程重启后用同一 ID 再
// Run 即从快照续跑（BuildPlan 决定跳过哪些已完成节点）。input 只在首次
// 执行时生效并随快照持久化；续跑时传 nil 或传同一份输入（不一致即报
// ErrInputMismatch，不静默换输入）。
//
// 挂起等人工决策时返回 (Result{Status: waiting_approval}, nil)——与
// agentloop 的挂起形态同款：挂起是正常结果，不是错误。
//
// 并发约束：同一 runID 的多个执行者应事先由宿主串行化（cluster 的 taskboard
// 认领即是这一层）。StoreCAS 只能拒绝「序号不更大」的陈旧结果；两个执行者
// 从同一快照起跑、各自推进序号时，较高序号会被接受——已完成的工作可能被
// 重做，但工具副作用仍由 pipeline 幂等闸拦住（不重复施加）。
func (e *Engine) Run(ctx context.Context, runID string, input Values) (*Result, error) {
	if runID == "" {
		return nil, ErrRunIDRequired
	}
	if err := e.committer.SeedFromStore(ctx, runID); err != nil {
		return nil, errors.Wrap(err, "回灌快照序号基线失败", "run_id", runID)
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !exists {
		st = newRunState(runID, input)
		if verr := e.bindVersion(st); verr != nil {
			return nil, verr
		}
		e.emit(ctx, st, EventRunStarted, map[string]any{"status": contract.StatusRunning})
		if cerr := e.commit(ctx, st, contract.StatusRunning); cerr != nil {
			return nil, cerr
		}
	} else {
		if verr := e.bindVersion(st); verr != nil {
			return nil, verr
		}
		if len(input) > 0 {
			same, cerr := equalValues(input, st.inputValue())
			if cerr != nil {
				return nil, cerr
			}
			if !same {
				return nil, errors.Wrap(ErrInputMismatch, "同一 runID 的续跑必须用同一份根输入", "run_id", runID)
			}
		}
		if st.statusValue() == contract.StatusWaitingApproval {
			expired, eerr := e.expireIfNeeded(ctx, st)
			if eerr != nil {
				return nil, eerr
			}
			if expired {
				return e.resultFromState(st), errors.Wrap(ErrGateExpired, "挂起超过决策时限，运行已落 failed", "run_id", runID)
			}
			// 子流程内的闸：时限归子执行器，父级只负责驱动它物化。
			if sub, serr := e.subExpired(ctx, st); serr != nil {
				return nil, serr
			} else if sub {
				p := st.pending()
				n, _ := e.graph.Node(p.node)
				child, cerr := New(e.cfg, n.Sub)
				if cerr != nil {
					return nil, errors.Wrap(cerr, "子流程执行器装配失败", "node", n.ID)
				}
				_, rerr := child.Run(ctx, p.target, nil)
				if rerr == nil {
					rerr = errors.Wrap(ErrGateExpired, "子流程挂起超过决策时限")
				}
				return e.finishFailedNode(ctx, st, n, p.try, rerr)
			}
			return e.resultFromState(st), nil
		}
	}

	inner := checkpoint.BuildPlan(e.graph.stepDefs(), ptrSnapshot(st.snapshotForPlan()))
	if inner.Blocked() {
		return nil, blockedError(runID, inner)
	}
	if len(inner.Run) == 0 {
		res := e.resultFromState(st)
		status := st.statusValue()
		switch contract.ClassifyStatus(status) {
		case contract.StatusTerminal:
			if status == contract.StatusSucceeded {
				return res, nil
			}
			return res, errors.Wrapf(ErrTerminal, "运行状态为 %s，继续执行需显式 Reopen/Rerun", status)
		case contract.StatusUnknown:
			// 词表外状态可能是宿主自定义终态：判不了就不放行（与 kernel
			// 对词表外状态的口径一致）。
			return nil, errors.Wrapf(ErrBlocked, "运行状态 %q 不在词表内（可能是宿主自定义终态），拒绝自动收口", status)
		}
		// 过程态但所有节点都已完成（典型：最后一个波次提交后、终态提交前
		// 进程退出）：补一次终态提交，不重跑任何节点。
		e.emit(ctx, st, EventRunFinished, map[string]any{"status": contract.StatusSucceeded})
		if cerr := e.commit(ctx, st, contract.StatusSucceeded); cerr != nil {
			return res, cerr
		}
		return e.resultFromState(st), nil
	}
	if exists {
		e.emit(ctx, st, EventRunStarted, map[string]any{"status": st.statusValue(), "resume": true})
	}
	return e.execute(ctx, st, inner)
}

// ptrSnapshot 取地址（BuildPlan 区分 nil 快照 = 首次执行）。
func ptrSnapshot(s checkpoint.Snapshot) *checkpoint.Snapshot { return &s }

// blockedError 把内核的阻断异常展开进错误文本（宿主一眼看到原因）。
func blockedError(runID string, p checkpoint.Plan) error {
	detail := ""
	for i, a := range p.Anomalies {
		if a.Kind != checkpoint.AnomalyCompleteWithPending &&
			a.Kind != checkpoint.AnomalyUnknownStatus &&
			a.Kind != checkpoint.AnomalySideEffectConflict {
			continue
		}
		if i > 0 {
			detail += "; "
		}
		detail += string(a.Kind) + ": " + a.Detail
	}
	if detail == "" {
		detail = "内核拒绝自动重开（需宿主显式决定）"
	}
	return errors.Wrap(ErrBlocked, detail, "run_id", runID)
}

// Reopen 显式重开一次运行（宿主决定）：把指定节点移出完成集，状态置
// running。nodeIDs 为空 = 只重开状态（典型：图新增了节点，或 failed 后想
// 从剩余节点继续）。
//
// 依赖级联不在这里写：被移除节点的下游在 BuildPlan 眼里是「已完成但前驱
// 不满足」，自动进入 Run 集合（kernel 的依赖可信边界）。本包只提供
// 「从 Done 移除」这个显式动作，其余判据归 kernel。
func (e *Engine) Reopen(ctx context.Context, runID string, nodeIDs ...string) error {
	if runID == "" {
		return ErrRunIDRequired
	}
	if err := e.committer.SeedFromStore(ctx, runID); err != nil {
		return errors.Wrap(err, "回灌快照序号基线失败", "run_id", runID)
	}
	st, exists, err := e.loadState(ctx, runID)
	if err != nil {
		return err
	}
	if !exists {
		return errors.Newf("工作流 %s 还没有快照，无法重开（先 Run）", runID)
	}
	if verr := e.bindVersion(st); verr != nil {
		return verr
	}
	if st.statusValue() == contract.StatusWaitingApproval {
		return errors.Wrap(ErrAwaitingDecision, "挂起中的运行先落决策再重开", "run_id", runID)
	}
	for _, id := range nodeIDs {
		if _, ok := e.graph.Node(id); !ok {
			return errors.Wrapf(ErrUnknownNode, "节点 %s 不在图内", id)
		}
	}
	st.mu.Lock()
	for _, id := range nodeIDs {
		st.removeDone(id)
		st.clearNodeProgress(id)
	}
	st.clearPending()
	st.mu.Unlock()
	return e.commit(ctx, st, contract.StatusRunning)
}

// Rerun 重开并立即执行（Reopen + Run）。nodeIDs 为空 = 从当前进度继续/补跑
// 图中新增的节点。
//
// 配置了 Artifacts 时，重开前先按产物摘要判失效（K-03）：输入/输出引用变化
// 的已完成节点及其下游并入重开集；未受影响的并行分支保持完成。判定失败
// （读取/记录不一致）直接返回错误，不带着未知失效状态重跑。
func (e *Engine) Rerun(ctx context.Context, runID string, nodeIDs ...string) (*Result, error) {
	stale, err := e.Stale(ctx, runID)
	if err != nil {
		return nil, err
	}
	reopen := append([]string(nil), nodeIDs...)
	reopen = append(reopen, stale...)
	if err := e.Reopen(ctx, runID, reopen...); err != nil {
		return nil, err
	}
	return e.Run(ctx, runID, nil)
}

// resultFromState 从状态投影出结果（按图声明顺序，稳定）。
func (e *Engine) resultFromState(st *runState) *Result {
	st.mu.Lock()
	defer st.mu.Unlock()
	res := &Result{
		RunID:         st.runID,
		Status:        st.status,
		Outputs:       make(map[string]Values, len(st.outputs)),
		PendingNode:   st.pendingNode,
		PendingToken:  st.pendingToken,
		PendingPrompt: st.pendingPrompt,
		EmitFailed:    st.emitFailed,
	}
	for _, n := range e.graph.nodes {
		if out, ok := st.outputs[n.ID]; ok {
			res.Outputs[n.ID] = out.Clone()
		}
	}
	for _, n := range e.graph.nodes {
		status := st.nodeStatus[n.ID]
		if status == "" && st.doneSet[n.ID] {
			status = contract.StatusSucceeded
		}
		if status == "" && st.outputs[n.ID] == nil {
			continue
		}
		step := Step{
			ID: n.ID, Label: n.Label, Kind: n.Kind,
			Status: status, Attempt: st.attempts[n.ID],
			Output: st.outputs[n.ID].Clone(), Error: st.errs[n.ID],
		}
		res.Steps = append(res.Steps, step)
	}
	return res
}
