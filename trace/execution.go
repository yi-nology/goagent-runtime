package trace

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/cost"
	"github.com/yi-nology/goagent-kernel/delegate"

	"github.com/yi-nology/goagent-runtime/artifactstore"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/externalharness"
)

// 事件类型：除 agentloop/workflow 自有事件外，执行身份/产物/成本/交接由宿主
// 按同一份载荷约定发布。Trace 只投影，不发布。
const (
	// EventCostRecorded 一条成本事件（载荷见 CostTrace / CostPayload）。
	EventCostRecorded = "cost_recorded"
	// EventHandoffReceipt 一次交接回执（载荷见 HandoffEvent）。
	EventHandoffReceipt = "handoff_receipt"
	// EventExecutionResult 一次外部执行结果（载荷见 ExecutionResult；原生
	// Loop 已有细粒度事件，不需要发这一条）。
	EventExecutionResult = "execution_result"
)

// 成本维度保留键（宿主写进 cost Event.Dims；跨执行模型归因用）。
const (
	// DimensionExecutor 执行体身份。
	DimensionExecutor = "executor"
	// DimensionAttempt 尝试代次（字符串形式的整数）。
	DimensionAttempt = "attempt"
	// DimensionStep 步骤身份（与 cost.DimStep 同值）。
	DimensionStep = cost.DimStep
)

// ArtifactTrace 一次产物登记（`artifact_registered` 投影）。
type ArtifactTrace struct {
	// ID 产物身份。
	ID string
	// Digest 内容摘要（可空，兼容旧生产者）。
	Digest string
	// Kind / Title / MIME 宿主词形元数据。
	Kind  string
	Title string
	MIME  string
	// Size 字节数；Seq 时间线序号。
	Size int64
	Seq  int64
	// StepID 产物归属步骤（载荷带 step_id/node_id 时；空 = 归 Run）。
	StepID string
	// At 登记事件到达时刻。
	At time.Time
}

// ApprovalTrace 一次审批挂起（workflow gate 或 agentloop waiting_approval）。
type ApprovalTrace struct {
	// StepID 人工闸步骤（agentloop 审批为空）。
	StepID string
	// PendingToken 流程闸决策令牌。
	PendingToken string
	// InputDigest 被审批输入摘要（流程闸；审批绑定哪一版内容）。
	InputDigest string
	// CallID agentloop 挂起调用 ID。
	CallID string
	// At 挂起事件到达时刻。
	At time.Time
}

// HandoffTrace 一次交接/接管回执（宿主发布 `handoff_receipt`）。
type HandoffTrace struct {
	// From / To 交接双方（执行体/机器词形）。
	From string
	To   string
	// Status 回执状态（completed / failed / cancelled …）。
	Status string
	// Reason 失败/取消原因。
	Reason string
	// Generation 接管代次（Fence 同源；0 = 未声明）。
	Generation uint64
	// At 回执到达时刻。
	At time.Time
}

// CostTrace 一条成本事件投影。
type CostTrace struct {
	// Kind 计量种类（cost.Kind）。
	Kind string
	// Amount 计量值（>=0）。
	Amount int64
	// Dims 维度归属（含 executor/attempt/step 保留键时可按其归因）。
	Dims map[string]string
	// At 事件到达时刻。
	At time.Time
}

// UsageState 一次外部执行的用量可知性（Reported=false 时 Usage 无意义）。
type UsageState struct {
	// Usage 外部执行回报的用量（Reported=true 时有效）。
	Usage chat.Usage
	// Reported 执行方是否回报了用量。
	Reported bool
}

// ExecutionResult 外部执行模型的一次结果事件载荷（原生 Loop 走细粒度事件）。
//
// 宿主在 `delegate.Executor.Start` 返回后构造并发布；Trace 按 run_id 归位，
// 把执行体/机器/状态/用量/产物接进同一查询面。
type ExecutionResult struct {
	// RunID 目标运行身份（必填；与 trace 的 run_id 同锚点）。
	RunID string
	// Executor / Machine 执行体与执行机身份。
	Executor string
	Machine  string
	// SelectionReason 为什么选这个执行器（宿主词形，可空）。
	SelectionReason string
	// Status 终态词表（succeeded / failed / timed_out / cancelled …）。
	Status string
	// Error 失败原因（Status=failed 时）。
	Error string
	// StartedAt / EndedAt 执行起止（可空）。
	StartedAt time.Time
	EndedAt   time.Time
	// Usage / UsageReported 外部执行用量与可知性。
	Usage         chat.Usage
	UsageReported bool
	// Artifacts 产出物（ID + 可选摘要/元数据）。
	Artifacts []ArtifactTrace
}

// Validate 判执行结果事件载荷是否自洽。
func (e ExecutionResult) Validate() error {
	if strings.TrimSpace(e.RunID) == "" {
		return errors.New("trace: 执行结果事件缺 RunID")
	}
	if strings.TrimSpace(e.Status) == "" {
		return errors.New("trace: 执行结果事件缺 Status")
	}
	if e.EndedAt.IsZero() && !e.StartedAt.IsZero() {
		return errors.New("trace: 执行结果事件有开始时间但没有结束时间")
	}
	if e.UsageReported && e.Usage.TotalTokens < 0 {
		return errors.New("trace: 执行结果事件的用量为负")
	}
	return nil
}

// Payload 转成 eventbus 载荷。
func (e ExecutionResult) Payload() map[string]any {
	out := map[string]any{
		"run_id":         e.RunID,
		"status":         e.Status,
		"executor":       e.Executor,
		"machine":        e.Machine,
		"usage_reported": e.UsageReported,
	}
	if e.Error != "" {
		out["error"] = e.Error
	}
	if e.SelectionReason != "" {
		out["selection_reason"] = e.SelectionReason
	}
	if !e.StartedAt.IsZero() {
		out["started_at"] = e.StartedAt.Format(time.RFC3339Nano)
	}
	if !e.EndedAt.IsZero() {
		out["ended_at"] = e.EndedAt.Format(time.RFC3339Nano)
	}
	if e.UsageReported {
		out["usage"] = map[string]any{
			"prompt_tokens":     e.Usage.PromptTokens,
			"completion_tokens": e.Usage.CompletionTokens,
			"total_tokens":      e.Usage.TotalTokens,
		}
	}
	if len(e.Artifacts) > 0 {
		items := make([]map[string]any, 0, len(e.Artifacts))
		for _, a := range e.Artifacts {
			item := map[string]any{
				"artifact_id": a.ID,
				"digest":      a.Digest,
				"kind":        a.Kind,
				"title":       a.Title,
				"mime":        a.MIME,
				"size":        a.Size,
				"seq":         a.Seq,
			}
			if a.StepID != "" {
				item["step_id"] = a.StepID
			}
			items = append(items, item)
		}
		out["artifacts"] = items
	}
	return out
}

// FromDelegate 用 kernel delegate 的结果构造执行结果事件。
//
// Usage 由宿主提供（delegate.Result 只声明 UsageReporting，不承载 token 数）；
// Artifacts 字符串原样作为产物 ID。宿主要给摘要/元数据时直接构造
// ExecutionResult。
func FromDelegate(runID, executor, machine string, res delegate.Result, usage chat.Usage, usageReported bool) ExecutionResult {
	ev := ExecutionResult{
		RunID:         runID,
		Executor:      executor,
		Machine:       machine,
		Status:        traceStatus(res.Lifecycle),
		Error:         res.Reason,
		Usage:         usage,
		UsageReported: usageReported,
	}
	for _, id := range res.Artifacts {
		ev.Artifacts = append(ev.Artifacts, ArtifactTrace{ID: id})
	}
	return ev
}

// HandoffEvent 一次交接回执事件。
type HandoffEvent struct {
	// From / To 交接双方。
	From string
	To   string
	// Status 回执状态。
	Status string
	// Reason 原因（失败/取消时）。
	Reason string
	// Generation 接管代次。
	Generation uint64
}

// Payload 转成 eventbus 载荷。
func (h HandoffEvent) Payload() map[string]any {
	out := map[string]any{
		"from":       h.From,
		"to":         h.To,
		"status":     h.Status,
		"generation": h.Generation,
	}
	if h.Reason != "" {
		out["reason"] = h.Reason
	}
	return out
}

// CostPayload 把 kernel cost.Event 转成 eventbus 载荷（校验在入口做）。
func CostPayload(ev cost.Event) (map[string]any, error) {
	if err := ev.Validate(); err != nil {
		return nil, errors.Wrap(err, "trace: 成本事件不合法")
	}
	dims := make(map[string]any, len(ev.Dims))
	for k, v := range ev.Dims {
		dims[k] = v
	}
	return map[string]any{
		"kind":   string(ev.Kind),
		"amount": ev.Amount,
		"dims":   dims,
	}, nil
}

// applyIdentity 把执行体/机器/选择原因写进 Run（首个非空值即执行身份）。
func applyIdentity(run *RunTrace, payload map[string]any) {
	if run.Executor == "" {
		run.Executor = payloadString(payload, "executor")
	}
	if run.Machine == "" {
		run.Machine = payloadString(payload, "machine")
	}
	if run.SelectionReason == "" {
		run.SelectionReason = payloadString(payload, "selection_reason")
	}
}

// handleExecution 投影身份之外的跨模型事件。返回是否已消费。
func handleExecution(run *RunTrace, typ string, payload map[string]any, at time.Time) bool {
	switch typ {
	case artifactstore.EventType:
		run.Artifacts = append(run.Artifacts, artifactFromPayload(payload, at))
	case EventCostRecorded:
		run.Costs = append(run.Costs, CostTrace{
			Kind:   payloadString(payload, "kind"),
			Amount: payloadInt64(payload, "amount"),
			Dims:   payloadStringMap(payload, "dims"),
			At:     at,
		})
	case EventHandoffReceipt:
		run.Handoffs = append(run.Handoffs, HandoffTrace{
			From:       payloadString(payload, "from"),
			To:         payloadString(payload, "to"),
			Status:     payloadString(payload, "status"),
			Reason:     payloadString(payload, "reason"),
			Generation: uint64(payloadInt64(payload, "generation")),
			At:         at,
		})
	case EventExecutionResult:
		applyExecutionResult(run, payload, at)
	default:
		return false
	}
	return true
}

func artifactFromPayload(payload map[string]any, at time.Time) ArtifactTrace {
	id := payloadString(payload, "artifact_id")
	if id == "" {
		id = payloadString(payload, "id")
	}
	step := payloadString(payload, "step_id")
	if step == "" {
		step = payloadString(payload, "node_id")
	}
	return ArtifactTrace{
		ID:     id,
		Digest: payloadString(payload, "digest"),
		Kind:   payloadString(payload, "kind"),
		Title:  payloadString(payload, "title"),
		MIME:   payloadString(payload, "mime"),
		Size:   payloadInt64(payload, "size"),
		Seq:    payloadInt64(payload, "seq"),
		StepID: step,
		At:     at,
	}
}

func applyExecutionResult(run *RunTrace, payload map[string]any, at time.Time) {
	applyIdentity(run, payload)
	if s := payloadString(payload, "status"); s != "" {
		run.Status = s
		if terminalStatus(s) {
			run.EndedAt = at
		}
	}
	if e := payloadString(payload, "error"); e != "" {
		run.Error = e
	}
	if reported, ok := payloadBool(payload, "usage_reported"); ok {
		run.ExecutionUsageSet = true
		run.ExecutionUsage.Reported = reported
		if reported {
			if u, ok := payloadUsage(payload["usage"]); ok {
				run.ExecutionUsage.Usage = u
			}
		}
	}
	if raw, ok := payload["artifacts"].([]any); ok {
		for _, item := range raw {
			if m, ok := item.(map[string]any); ok {
				run.Artifacts = append(run.Artifacts, artifactFromPayload(m, at))
			}
		}
	}
	if raw, ok := payload["artifacts"].([]map[string]any); ok {
		for _, m := range raw {
			run.Artifacts = append(run.Artifacts, artifactFromPayload(m, at))
		}
	}
}

// appendApproval 去重追加审批节点（同一挂起不重复记）。
func appendApproval(run *RunTrace, a ApprovalTrace) {
	for _, existing := range run.Approvals {
		if existing.CallID != "" && existing.CallID == a.CallID {
			return
		}
		if existing.StepID != "" && existing.StepID == a.StepID &&
			existing.PendingToken != "" && existing.PendingToken == a.PendingToken {
			return
		}
	}
	run.Approvals = append(run.Approvals, a)
}

// Artifacts 会话全部产物（按 Run/到达序）。
func (c *Collector) Artifacts(sessionID string) []ArtifactTrace {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []ArtifactTrace
	if s := c.sessions[sessionID]; s != nil {
		for _, run := range s.Runs {
			out = append(out, cloneArtifacts(run.Artifacts)...)
		}
	}
	return out
}

// Approvals 会话全部审批挂起（按 Run/到达序）。
func (c *Collector) Approvals(sessionID string) []ApprovalTrace {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []ApprovalTrace
	if s := c.sessions[sessionID]; s != nil {
		for _, run := range s.Runs {
			out = append(out, append([]ApprovalTrace(nil), run.Approvals...)...)
		}
	}
	return out
}

// Handoffs 会话全部交接/接管回执（按 Run/到达序）。
func (c *Collector) Handoffs(sessionID string) []HandoffTrace {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []HandoffTrace
	if s := c.sessions[sessionID]; s != nil {
		for _, run := range s.Runs {
			out = append(out, append([]HandoffTrace(nil), run.Handoffs...)...)
		}
	}
	return out
}

// CostTotal 按维度分组的成本合计（同 Kind 才可相加）。
type CostTotal struct {
	// Kind 计量种类。
	Kind string
	// Dims 分组维度（请求的维度子集，缺失维度不出现）。
	Dims map[string]string
	// Amount 合计（>=0）。
	Amount int64
}

// CostBy 按维度子集聚合成本（同一计量种类才相加）。
//
// dims 为空时按 executor 分组；executor/attempt/step 三个保留键由
// DimensionExecutor/DimensionAttempt/DimensionStep 表达。结果按
// (Kind, 维度键) 排序，确定性。
func (c *Collector) CostBy(sessionID, runID string, dims ...string) []CostTotal {
	if len(dims) == 0 {
		dims = []string{DimensionExecutor}
	}
	group := slices.Clone(dims)
	slices.Sort(group)
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sessions[sessionID]
	if s == nil {
		return nil
	}
	totals := map[string]*CostTotal{}
	for _, run := range s.Runs {
		if runID != "" && run.RunID != runID {
			continue
		}
		for _, ev := range run.Costs {
			keyDims := make(map[string]string, len(group))
			parts := make([]string, 0, len(group))
			for _, d := range group {
				if v, ok := ev.Dims[d]; ok && v != "" {
					keyDims[d] = v
				}
				parts = append(parts, d+"="+keyDims[d])
			}
			key := ev.Kind + "\x1f" + strings.Join(parts, "\x1f")
			total := totals[key]
			if total == nil {
				total = &CostTotal{Kind: ev.Kind, Dims: keyDims}
				totals[key] = total
			}
			total.Amount += ev.Amount
		}
	}
	out := make([]CostTotal, 0, len(totals))
	for _, total := range totals {
		out = append(out, CostTotal{Kind: total.Kind, Dims: maps.Clone(total.Dims), Amount: total.Amount})
	}
	slices.SortFunc(out, func(a, b CostTotal) int {
		if a.Kind != b.Kind {
			return strings.Compare(a.Kind, b.Kind)
		}
		return strings.Compare(dimsKey(a.Dims), dimsKey(b.Dims))
	})
	return out
}

// Answer 九问的单次查询投影（某一 Run；runID 空 = 最近一次）。
//
// 回答：谁执行的（Executor）/在哪（Machine）/为何选它（SelectionReason）/
// 消耗多少（Usage）/产物（Artifacts）/是否接管（Handoffs）/审批绑定
// （Approvals）/失败原因（Error）/能否恢复（Recoverable）。
type Answer struct {
	SessionID       string
	RunID           string
	Executor        string
	Machine         string
	SelectionReason string
	Status          string
	Error           string
	Usage           UsageSummary
	Artifacts       []ArtifactTrace
	Approvals       []ApprovalTrace
	Handoffs        []HandoffTrace
	Costs           []CostTrace
	// Recoverable 运行仍在可恢复状态（created/running/waiting_approval）。
	Recoverable bool
}

// Answer 取某次运行的九问答案；runID 为空取最近一次运行。
func (c *Collector) Answer(sessionID, runID string) (Answer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sessions[sessionID]
	if s == nil || len(s.Runs) == 0 {
		return Answer{}, false
	}
	idx := -1
	if runID == "" {
		// 取最近一次**有 run_id** 的运行；无 run_id 的事件（宿主漏带载荷键）
		// 建出的匿名 Run 不作为「最近一次执行」。
		for i := len(s.Runs) - 1; i >= 0; i-- {
			if s.Runs[i].RunID != "" {
				idx = i
				break
			}
		}
	} else {
		for i := range s.Runs {
			if s.Runs[i].RunID == runID {
				idx = i
				break
			}
		}
	}
	if idx < 0 {
		return Answer{}, false
	}
	run := s.Runs[idx]
	return Answer{
		SessionID:       sessionID,
		RunID:           run.RunID,
		Executor:        run.Executor,
		Machine:         run.Machine,
		SelectionReason: run.SelectionReason,
		Status:          run.Status,
		Error:           run.Error,
		Usage:           usageSummaryOf(run),
		Artifacts:       cloneArtifacts(run.Artifacts),
		Approvals:       append([]ApprovalTrace(nil), run.Approvals...),
		Handoffs:        append([]HandoffTrace(nil), run.Handoffs...),
		Costs:           cloneCosts(run.Costs),
		Recoverable:     recoverable(run.Status),
	}, true
}

func recoverable(status string) bool {
	if status == "" {
		return true // 仍是开启中的执行（尚未观测到终态）
	}
	return !terminalStatus(status)
}

// terminalStatus 判状态是否终态：contract 词表 + delegate 生命周期同义值
// （外部执行结果可能直接带 `completed`/`timeout` 等 delegate 词）。
func terminalStatus(status string) bool {
	if contract.IsTerminalStatus(status) {
		return true
	}
	switch status {
	case string(delegate.LifecycleCompleted), string(delegate.LifecycleFailed),
		string(delegate.LifecycleTimeout), string(delegate.LifecycleCancelled),
		string(delegate.LifecycleRejected), string(delegate.LifecycleUnsupported):
		return true
	default:
		return false
	}
}

// traceStatus 把 delegate 生命周期映射到 contract 终态词（Trace 读面统一用
// 一套状态词；`completed` 在 contract 里对应的就是 succeeded）。
func traceStatus(l delegate.Lifecycle) string {
	switch l {
	case delegate.LifecycleCompleted:
		return contract.StatusSucceeded
	case delegate.LifecycleFailed, delegate.LifecycleRejected, delegate.LifecycleUnsupported:
		return contract.StatusFailed
	case delegate.LifecycleTimeout:
		return contract.StatusTimedOut
	case delegate.LifecycleCancelled:
		return contract.StatusCancelled
	default:
		return contract.StatusRunning
	}
}

// usageSummaryOf 单个 Run 的用量读数（含外部执行结果的可知性）。
func usageSummaryOf(run RunTrace) UsageSummary {
	out := UsageSummary{
		Known:         run.Usage,
		ReportedTurns: run.UsageReportedTurns,
		UnknownTurns:  run.UsageUnknownTurns,
	}
	if run.ExecutionUsageSet {
		if run.ExecutionUsage.Reported {
			out.Known.PromptTokens += run.ExecutionUsage.Usage.PromptTokens
			out.Known.CompletionTokens += run.ExecutionUsage.Usage.CompletionTokens
			out.Known.TotalTokens += run.ExecutionUsage.Usage.TotalTokens
			out.ReportedExecutions++
		} else {
			out.UnknownExecutions++
		}
	}
	return out
}

func cloneArtifacts(in []ArtifactTrace) []ArtifactTrace {
	return append([]ArtifactTrace(nil), in...)
}

func cloneCosts(in []CostTrace) []CostTrace {
	out := make([]CostTrace, len(in))
	for i, ev := range in {
		out[i] = ev
		out[i].Dims = maps.Clone(ev.Dims)
	}
	return out
}

func dimsKey(dims map[string]string) string {
	keys := make([]string, 0, len(dims))
	for k := range dims {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+dims[k])
	}
	return strings.Join(parts, ";")
}

func payloadInt64(payload map[string]any, key string) int64 {
	switch v := payload[key].(type) {
	case int:
		return int64(v)
	case int64:
		return v
	case float64:
		return int64(v)
	case uint64:
		return int64(v)
	default:
		return 0
	}
}

func payloadBool(payload map[string]any, key string) (bool, bool) {
	v, ok := payload[key]
	if !ok {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

func payloadStringMap(payload map[string]any, key string) map[string]string {
	raw, ok := payload[key].(map[string]any)
	if !ok {
		if direct, ok := payload[key].(map[string]string); ok {
			return maps.Clone(direct)
		}
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		} else {
			out[k] = fmt.Sprint(v)
		}
	}
	return out
}

// FromHarnessEvent 把外部 Harness 的 Finished 事件映射成统一的执行结果事件。
//
// usage 数由宿主提供（delegate.Result 只声明 UsageReporting，不承载 token
// 数）；不知道数值时 usageReported=false，trace 会把它记成
// UnknownExecutions（不补零）。基础设施故障（ev.Err）按 failed 收口。
func FromHarnessEvent(ev externalharness.Event, usage chat.Usage, usageReported bool) ExecutionResult {
	if !usageReported && ev.UsageReported {
		usage = chat.Usage{
			PromptTokens:     int(ev.Usage.PromptTokens),
			CompletionTokens: int(ev.Usage.CompletionTokens),
			TotalTokens:      int(ev.Usage.TotalTokens),
		}
		usageReported = true
	}
	status := traceStatus(ev.Result.Lifecycle)
	errText := ev.Result.Reason
	if ev.Err != nil {
		status = contract.StatusFailed
		errText = ev.Err.Error()
	}
	out := ExecutionResult{
		RunID:         string(ev.Execution),
		Executor:      ev.Executor,
		Machine:       ev.Machine,
		Status:        status,
		Error:         errText,
		StartedAt:     ev.StartedAt,
		EndedAt:       ev.EndedAt,
		Usage:         usage,
		UsageReported: usageReported,
	}
	for _, id := range ev.Result.Artifacts {
		out.Artifacts = append(out.Artifacts, ArtifactTrace{ID: id})
	}
	return out
}
