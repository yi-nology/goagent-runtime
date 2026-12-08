// Package trace —— 运行时可观测的 **Trace 读模型**（issue #42，W5）。
//
// # 定位：事件是真相，这里只投影
//
// kernel eventbus 给事件面判据，本包把事件流投影成
// Session → Run → {Turn → ToolCall | Step → Attempt} 的层级视图，并回答
// 运营侧的八问。**不落库、不解释判据、不改事件面**——层级是读模型，删掉它
// 不损失任何状态。
//
// 两种执行模型共享 Session→Run 读面、但控制流分层不同（ADR-0010）：
// Loop 走 Turn/ToolCall（回合由模型驱动），Pipeline 走 Step/Attempt
// （步骤由依赖图驱动）。Step 带 kind / executor / 人工闸令牌 / 被审批输入
// 摘要；Attempt 带尝试号与失败原因——「谁执行的、第几次、审批绑定哪版」
// 在同一查询面可答。
//
// # 挂载
//
// Collector 实现事件消费形态（Sink() 出 observe.Sink），挂到任意
// Observer 注入面即可：
//
//	c := trace.NewCollector()
//	rt, _ := runtime.NewEmbedded(runtime.Config{Observer: c.Sink(), ...})
//	// cluster：Config.Observer 同理（事件经 PG 面转发到本地总线）
//
// # 八问 → 查询（issue #42）
//
//  1. 一个 Session 有多少次 Run？            → RunCount
//  2. 一次 Run 经历多少个 Turn？             → TurnCount（Turn ≈ 回合 =
//     一次模型调用驱动的轮次，事件面 round_start 计数）
//  3. 哪个 ToolCall 最慢？                   → SlowestToolCall
//     （tool_call → tool_result 按 call_id 配对计时）
//  4. 哪次模型调用失败？                     → Failures（RunID + FailedRound
//     = 失败发生在第几轮模型调用 + 错误文本）
//  5. 谁执行的、在哪执行、是否接管？         → Answer.Executor / Machine /
//     Handoffs（事件载荷 executor/machine + 宿主发布的 handoff_receipt）。
//     注意：执行**所有权**（Worker Owner / Fence）仍在 taskboard 任务板上，
//     走 cluster.Board().List；事件里的执行身份是观测面，不是执行权判据。
//  6. 任务为什么被暂停？                     → PauseReason（awaiting_approval
//     + 挂起调用 ID）
//  7. 为什么最终进入 failed？                → TerminalFailure（终态 failed
//     的错误文本）
//  8. 消耗了多少 Token？                     → Usage / UsageSummary
//     （chat.ChatResponse.Usage 随 round 事件出面后聚合；**未上报 = unknown，
//     不补零**——Usage 只返回已知合计，UsageSummary 另给已上报/未上报轮次）
//
// # 层级与身份
//
// run_id 由 agentloop 每次 Run/Approve 铸造、注进每个事件 payload——
// Trace 按它切分 Run。挂起（awaiting）与续跑（Approve）是两次执行 = 两个
// Run 记录（同一会话下相邻，宿主可按 PendingCallID 关联）。
//
// # 跨执行模型的身份、产物、成本与审批（#87）
//
// 同一 Session→Run 读面下，三种执行模型各自投递自己会投的事件：
//
//   - 原生 Loop / Workflow：事件载荷带 executor/machine/selection_reason；
//     Trace 写进 Run（首个非空值）与 Step/Attempt；
//   - 外部执行模型：宿主在 `delegate.Executor.Start` 返回后发布
//     `execution_result`（`ExecutionResult.Payload` / `FromDelegate`），
//     Trace 归位执行体/机器/状态/用量/产物；
//   - 产物：`artifact_registered`（`artifactstore.EventType`）；成本：
//     `cost_recorded`（`CostPayload`，保留维度 executor/attempt/step）；
//     交接/接管：`handoff_receipt`（`HandoffEvent`，观测回执，不是执行权判据）。
//
// 九问用 `Collector.Answer(sessionID, runID)` 一次取齐；成本按维度归因用
// `Collector.CostBy`。
//
// 事件命名法与词表单源的裁决（snake_case 为法 / `agent.*` 冻结不扩张 /
// run 身份走载荷键不新造事件族 / worker 身份留任务板）见 ADR-0011。
// 生命周期: Experimental（v0.9.0 定级基线；ADR-004 波次接入 api-lifecycle 清单）
package trace

import (
	"sync"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
)

// Collector 事件流 → 层级视图的内存投影。
//
// 并发安全（事件回调与查询可能来自不同 goroutine）；查询返回**副本**——
// 拿到之后 Collector 继续演进不影响已取快照。内存驻留型：进程退出即失
// （要长期留存请宿主自行落库，本包不带存储面）。
type Collector struct {
	mu       sync.Mutex
	sessions map[string]*SessionTrace
}

// NewCollector 建投影器。
func NewCollector() *Collector {
	return &Collector{sessions: map[string]*SessionTrace{}}
}

// Sink 出 observe.Sink 形态（挂 Runtime/cluster 的 Observer 注入面）。
func (c *Collector) Sink() func(eventbus.Event) {
	return c.Handle
}

// Reset 丢弃指定会话的内存投影；sessionID 为空时清空全部会话。
//
// Collector 是内存驻留型投影（不带存储面），长驻进程在会话归档/落库后
// 调本方法回收内存，避免 sessions map 随运行时间无界增长。
func (c *Collector) Reset(sessionID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sessionID == "" {
		clear(c.sessions)
		return
	}
	delete(c.sessions, sessionID)
}

// SessionTrace 一个会话的 Trace（副本形态）。
type SessionTrace struct {
	ID   string
	Runs []RunTrace
}

// RunTrace 一次执行（副本形态）。
type RunTrace struct {
	RunID     string
	StartedAt time.Time
	// EndedAt 终态/挂起事件到达时刻；零值 = 仍开启（进程死在执行中等）。
	EndedAt time.Time
	// Status 终态词表（succeeded / failed / timed_out / waiting_approval）；
	// 空 = 未观测到状态事件。
	Status string
	// Error 失败原因（session_status 的 error 字段；仅 failed 时有值）。
	Error string
	// FailedRound 失败发生在第几轮模型调用（= 已观测轮数 + 1；非失败为 0）
	//——「哪次模型调用失败」的轮次答案。
	FailedRound int
	// PendingCallID 挂起等审批的调用 ID（Status=waiting_approval 时有值）。
	PendingCallID string
	// Turns 回合（按 round_start 到达序）。
	Turns []TurnTrace
	// Steps 定步执行模型的步骤/尝试（workflow.* 事件投影；Loop 运行为空）。
	// 与 Turns 并列：两种执行模型共享 Session→Run 读面，但控制流不同（ADR-0010）。
	Steps []StepTrace
	// Usage 本 Run 中**已上报**轮次的 Token 合计（未上报轮次不计入，
	// 不补零——零值可能是「真零」也可能是「没数据」，两者由下面的计数区分）。
	Usage chat.Usage
	// UsageReportedTurns / UsageUnknownTurns 已上报 / 未上报用量的轮次数。
	// 两者之和 = Turns 数（每个 round_start 恰好归入一类）。
	UsageReportedTurns int
	UsageUnknownTurns  int
	// Executor / Machine 执行体与执行机身份（事件载荷 executor/machine；
	// 首个非空值即本次执行身份，接管/换执行体由 Handoffs/Attempts 记录）。
	Executor string
	Machine  string
	// SelectionReason 为什么选这个执行器（宿主词形；可空）。
	SelectionReason string
	// ExecutionUsageSet / ExecutionUsage 外部执行模型的用量（原生 Loop 走
	// 逐轮 usage；外部执行器只回报「有没有用量」，两者都进 UsageSummary）。
	ExecutionUsageSet bool
	ExecutionUsage    UsageState
	// Artifacts 本 Run 登记的产物（artifact_registered 投影）。
	Artifacts []ArtifactTrace
	// Approvals 本 Run 的审批挂起（workflow gate + agentloop waiting_approval）。
	Approvals []ApprovalTrace
	// Handoffs 交接/接管回执（宿主发布 handoff_receipt）。
	Handoffs []HandoffTrace
	// Costs 成本事件（宿主发布 cost_recorded；含 executor/attempt/step 维度）。
	Costs []CostTrace
}

// TurnTrace 一个回合（副本形态）。
type TurnTrace struct {
	Round     int
	StartedAt time.Time
	// Usage 本回合模型上报的用量；UsageReported=false 时本字段无意义
	//（「未上报」不是「上报了 0」）。
	Usage         chat.Usage
	UsageReported bool
	// ToolCalls 本回合的工具调用（按 call_id 配对计时）。
	ToolCalls []ToolCallTrace
}

// ToolCallTrace 一次工具调用（副本形态）。
type ToolCallTrace struct {
	CallID string
	Tool   string
	// StartedAt / EndedAt tool_call → tool_result 的到达时刻；EndedAt
	// 零值 = 未收口（执行中进程死掉等）。
	StartedAt time.Time
	EndedAt   time.Time
	// Outcome tool_result 的 outcome（applied / replayed / uncertain /
	// contended / failed / approval_denied …）。
	Outcome string
	// Bytes 结果字节数（审计轨迹面；tool_result 未带时为 0）。
	Bytes int
}

// Handle 消费一条事件（投影规则见包文档）。未知类型忽略——事件面是开放
// 词表，读模型只认自己会投影的那几种。
func (c *Collector) Handle(ev eventbus.Event) {
	if ev.SessionID == "" {
		return
	}
	at := ev.OccurredAt
	if at.IsZero() {
		at = time.Now()
	}
	runID := payloadString(ev.Payload, "run_id")

	c.mu.Lock()
	defer c.mu.Unlock()
	sess := c.sessions[ev.SessionID]
	if sess == nil {
		sess = &SessionTrace{ID: ev.SessionID}
		c.sessions[ev.SessionID] = sess
	}
	run := sess.run(runID, at)
	applyIdentity(run, ev.Payload)

	if handleWorkflow(run, ev.Type, ev.Payload, at) {
		return
	}
	if handleExecution(run, ev.Type, ev.Payload, at) {
		return
	}

	switch ev.Type {
	case agentloop.EventRoundStart:
		turn := TurnTrace{Round: payloadInt(ev.Payload, "round"), StartedAt: at}
		if u, ok := payloadUsage(ev.Payload["usage"]); ok {
			turn.Usage = u
			turn.UsageReported = true
			run.Usage.PromptTokens += u.PromptTokens
			run.Usage.CompletionTokens += u.CompletionTokens
			run.Usage.TotalTokens += u.TotalTokens
			run.UsageReportedTurns++
		} else {
			run.UsageUnknownTurns++
		}
		run.Turns = append(run.Turns, turn)
	case agentloop.EventToolCall:
		call := ToolCallTrace{
			CallID:    payloadString(ev.Payload, "call_id"),
			Tool:      payloadString(ev.Payload, "tool"),
			StartedAt: at,
		}
		run.currentTurn().ToolCalls = append(run.currentTurn().ToolCalls, call)
	case agentloop.EventToolResult:
		callID := payloadString(ev.Payload, "call_id")
		if t := run.findCall(callID); t != nil {
			t.EndedAt = at
			t.Outcome = payloadString(ev.Payload, "outcome")
			t.Bytes = payloadInt(ev.Payload, "bytes")
		}
	case agentloop.EventSessionState:
		run.Status = payloadString(ev.Payload, "status")
		run.Error = payloadString(ev.Payload, "error")
		run.PendingCallID = payloadString(ev.Payload, "pending_call_id")
		if run.Status == "waiting_approval" && run.PendingCallID != "" {
			appendApproval(run, ApprovalTrace{CallID: run.PendingCallID, At: at})
		}
		run.EndedAt = at
		if run.Status == "failed" && run.FailedRound == 0 {
			run.FailedRound = len(run.Turns) + 1
		}
	}
}

// runID 索引下取（或建）Run 记录。到达序即执行序（同会话执行不并发——
// 快照序号闸保证；跨副本同会话由 taskboard 单点执行保证）。
func (s *SessionTrace) run(runID string, at time.Time) *RunTrace {
	for i := range s.Runs {
		if s.Runs[i].RunID == runID {
			return &s.Runs[i]
		}
	}
	s.Runs = append(s.Runs, RunTrace{RunID: runID, StartedAt: at})
	return &s.Runs[len(s.Runs)-1]
}

// currentTurn 最近回合（round_start 必先于 tool_call 到达；防御性兜底：
// 没有回合时补一个匿名回合，不让调用丢出层级）。
func (r *RunTrace) currentTurn() *TurnTrace {
	if len(r.Turns) == 0 {
		r.Turns = append(r.Turns, TurnTrace{})
	}
	return &r.Turns[len(r.Turns)-1]
}

// findCall 在本 Run 全部回合里按 call_id 找未收口的调用（tool_result 追
// tool_call；找不到 = 事件乱序/外来事件，忽略）。
func (r *RunTrace) findCall(callID string) *ToolCallTrace {
	for ti := range r.Turns {
		for ci := range r.Turns[ti].ToolCalls {
			if r.Turns[ti].ToolCalls[ci].CallID == callID {
				return &r.Turns[ti].ToolCalls[ci]
			}
		}
	}
	return nil
}

// ---- 八问查询（返回副本；见包文档的问答映射）----

// RunCount 问 1：会话有多少次 Run（含未观测到终态的开启中执行）。
func (c *Collector) RunCount(sessionID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.sessions[sessionID]; s != nil {
		return len(s.Runs)
	}
	return 0
}

// TurnCount 问 2：某次 Run 经历多少个 Turn（round_start 计数）。
func (c *Collector) TurnCount(sessionID, runID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.sessions[sessionID]; s != nil {
		for i := range s.Runs {
			if s.Runs[i].RunID == runID {
				return len(s.Runs[i].Turns)
			}
		}
	}
	return 0
}

// SlowestToolCall 问 3：会话内耗时最长且已收口的工具调用。
// 未收口的调用（执行中进程死掉）没有耗时，不参与排名。
func (c *Collector) SlowestToolCall(sessionID string) (ToolCallTrace, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sessions[sessionID]
	if s == nil {
		return ToolCallTrace{}, false
	}
	var (
		slowest ToolCallTrace
		found   bool
	)
	for _, run := range s.Runs {
		for _, turn := range run.Turns {
			for _, call := range turn.ToolCalls {
				if call.EndedAt.IsZero() || call.StartedAt.IsZero() {
					continue
				}
				if !found || call.EndedAt.Sub(call.StartedAt) > slowest.EndedAt.Sub(slowest.StartedAt) {
					slowest = call
					found = true
				}
			}
		}
	}
	return slowest, found
}

// Failures 问 4：失败的执行清单（RunID + 失败轮次 + 错误文本）。
// 只含状态事件标 failed 的执行；错误文本缺失（外来事件）也列出。
func (c *Collector) Failures(sessionID string) []RunTrace {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []RunTrace
	if s := c.sessions[sessionID]; s != nil {
		for _, run := range s.Runs {
			if run.Status == "failed" {
				out = append(out, run.clone())
			}
		}
	}
	return out
}

// PauseReason 问 6：会话为什么被暂停——返回最近一次挂起的调用 ID
// （Status=waiting_approval 的执行）；ok=false = 没有挂起记录。
func (c *Collector) PauseReason(sessionID string) (pendingCallID string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.sessions[sessionID]; s != nil {
		for i := len(s.Runs) - 1; i >= 0; i-- {
			if s.Runs[i].Status == "waiting_approval" {
				return s.Runs[i].PendingCallID, true
			}
		}
	}
	return "", false
}

// TerminalFailure 问 7：会话最终 failed 的原因（最近一次 failed 执行的
// 错误文本）；ok=false = 没有 failed 记录。
func (c *Collector) TerminalFailure(sessionID string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.sessions[sessionID]; s != nil {
		for i := len(s.Runs) - 1; i >= 0; i-- {
			if s.Runs[i].Status == "failed" {
				return s.Runs[i].Error, true
			}
		}
	}
	return "", false
}

// UsageSummary 问 8 的完整读数：已知合计 + 已上报/未上报轮次。
//
// 为什么不能只返回 chat.Usage：零值同时表示「模型上报了 0」与「模型没上报」，
// 成本/配额判断必须能把两者分开（外部 Harness 常不回报用量）。
type UsageSummary struct {
	// Known 已上报用量的合计（未上报轮次/执行不计入）。
	Known chat.Usage
	// ReportedTurns / UnknownTurns 已上报 / 未上报用量的轮次数。
	ReportedTurns int
	UnknownTurns  int
	// ReportedExecutions / UnknownExecutions 外部执行结果已回报 / 未回报
	// 用量的次数（原生 Loop 为 0）。
	ReportedExecutions int
	UnknownExecutions  int
}

// Complete 报告用量的「可知性」是否完整：没有未上报轮次。
//
// 注意它不表示「用量大于 0」——完整上报的全零用量也是 Complete。
func (u UsageSummary) Complete() bool { return u.UnknownTurns == 0 && u.UnknownExecutions == 0 }

// Usage 问 8：会话 Token 的**已知合计**（全部 Run 中已上报轮次求和）。
//
// 未上报轮次不计入（不补零）。需要区分「真零」与「未知」用 UsageSummary。
func (c *Collector) Usage(sessionID string) chat.Usage {
	return c.UsageSummary(sessionID).Known
}

// UsageSummary 问 8 的完整读数（已知合计 + 未知轮次数）。
func (c *Collector) UsageSummary(sessionID string) UsageSummary {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out UsageSummary
	if s := c.sessions[sessionID]; s != nil {
		for _, run := range s.Runs {
			out.Known.PromptTokens += run.Usage.PromptTokens
			out.Known.CompletionTokens += run.Usage.CompletionTokens
			out.Known.TotalTokens += run.Usage.TotalTokens
			out.ReportedTurns += run.UsageReportedTurns
			out.UnknownTurns += run.UsageUnknownTurns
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
		}
	}
	return out
}

// Session 取整个会话的层级快照（深副本）。
func (c *Collector) Session(sessionID string) (SessionTrace, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sessions[sessionID]
	if s == nil {
		return SessionTrace{}, false
	}
	out := SessionTrace{ID: s.ID, Runs: make([]RunTrace, len(s.Runs))}
	for i := range s.Runs {
		out.Runs[i] = s.Runs[i].clone()
	}
	return out, true
}

// clone 深副本（查询返回值语义：拿到之后与 Collector 的演进脱钩）。
func (r RunTrace) clone() RunTrace {
	out := r
	if r.Turns != nil {
		out.Turns = make([]TurnTrace, len(r.Turns))
		for i := range r.Turns {
			out.Turns[i] = r.Turns[i]
			if r.Turns[i].ToolCalls != nil {
				out.Turns[i].ToolCalls = append([]ToolCallTrace(nil), r.Turns[i].ToolCalls...)
			}
		}
	}
	if r.Steps != nil {
		out.Steps = make([]StepTrace, len(r.Steps))
		for i := range r.Steps {
			out.Steps[i] = r.Steps[i].clone()
		}
	}
	out.Artifacts = cloneArtifacts(r.Artifacts)
	out.Approvals = append([]ApprovalTrace(nil), r.Approvals...)
	out.Handoffs = append([]HandoffTrace(nil), r.Handoffs...)
	out.Costs = cloneCosts(r.Costs)
	return out
}

// ---- payload 取值（事件载荷两种形态：进程内直发是原生类型，经 PG/SQLite
// 事件面往返后 JSON 解码成 map/float64——两种都要判得到）----

func payloadString(p map[string]any, key string) string {
	if p == nil {
		return ""
	}
	switch v := p[key].(type) {
	case string:
		return v
	}
	return ""
}

// payloadInt / intFrom / payloadInt64 共用同一条数值归一口径（单源
// payloadInt64，支持 int/int64/float64/uint64——float64 是 JSON 解码形态）。
func payloadInt(p map[string]any, key string) int {
	return int(payloadInt64(p, key))
}

// payloadUsage 计量取值：原生 *chat.Usage / chat.Usage（进程内直发）与
// map[string]any（JSON 往返后）双形态。
func payloadUsage(v any) (chat.Usage, bool) {
	switch u := v.(type) {
	case *chat.Usage:
		if u != nil {
			return *u, true
		}
	case chat.Usage:
		return u, true
	case map[string]any:
		return chat.Usage{
			PromptTokens:     intFrom(u["prompt_tokens"]),
			CompletionTokens: intFrom(u["completion_tokens"]),
			TotalTokens:      intFrom(u["total_tokens"]),
		}, true
	}
	return chat.Usage{}, false
}

func intFrom(v any) int {
	return int(anyToInt64(v))
}

// anyToInt64 任意数值形态 → int64 的归一口径（payloadInt64 的单源）。
func anyToInt64(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case uint64:
		return int64(n)
	}
	return 0
}
