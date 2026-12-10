// Package agentloop —— 可恢复的模型↔工具**回合循环**。
//
// # 它把哪些机制件串成一条链
//
//	chat.Model（供应商中立）⇄ 本循环 ⇄ pipeline（副作用施加）
//	每回合/每工具后 checkpoint 落快照（中断后从存储恢复，不重放副作用）
//	回合前 roundguard 判额度（预算用尽按策略强制收尾或停止）
//	全程经 Emitter 出事件（embedded 广播 / standalone 落库）
//
// # 恢复语义（本包的要点）
//
// 会话历史整体序列化进 checkpoint 快照（Fields["history"]）。进程死在
// 任意两个 commit 之间时，恢复点要么包含完整的「assistant 工具请求 +
// tool 结果回填」，要么两者都不包含——因为回填与提交在同一段顺序代码里。
// 恢复时若读到**不完整**的历史（assistant 请求了工具但结果缺失），视为
// 存储被外部篡改，fail-closed 报错，不猜——**除非**账本（invocation）背书：
// 账本里那条调用还没收口 ⇒ 它是崩溃窗口的合法产物（见 journal.go）。
//
// # 幂等键与 toolCallID
//
// 模型响应里的每个工具调用，ID 由编排侧（NewID）在入历史**之前**铸造：
// 它是 pipeline 副作用幂等键的原材料，恢复重放时同一调用必须同键——
// 否则闸把它当成另一个动作，重复施加的防护就漏了。
package agentloop

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/invocation"

	"github.com/oagentkit/guardx/toolfail"
	"github.com/oagentkit/promptx/steering"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/internal/eventutil"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// fieldHistory 快照 Fields 里会话历史的键。
const fieldHistory = "history"

// fieldControlConsumed 快照 Fields 里已消费控制信号的 ID 集合（JSON 数组）。
//
// 它是队列/Steer「恰一次注入」的唯一判据：控制面的 Ack 可能丢失，但快照
// 与消息同段提交；恢复后按这份集合跳过已进历史的条目，再补 Ack。
const fieldControlConsumed = "control_consumed"

// defaultForceFinalPrompt 强制收尾提示词缺省文案（宿主未注入 ForceFinalPrompt
// 时回落到这里；文案逐字保留=兼容基线）。
// 判据单源 promptx/steering.ForceFinalPrompt（promptx#143 收编件；文案
// 逐字不变=兼容基线）。
func defaultForceFinalPrompt() string {
	return steering.ForceFinalPrompt
}

// budgetDeniedObservation 额度闸拒绝调用时回喂模型的工具观察文本。
//
// 额度用尽时这次调用**确定未施加**——如实回喂，模型下轮看到的是真相
// （「没做」），而不是悬着一条没有结果的工具请求（协议上不成立，且
// verifyHistory 会把整份历史判成「半截」⇒ 会话报废）。
// 判据单源 toolfail.Observation（guardx#237 收编件；措辞逐字不变）。
func budgetDeniedObservation() string {
	return toolfail.Observation(toolfail.NotAppliedBudgetDenied)
}

// 事件类型词表（eventbus typ 字段取值）。
//
// 工具事件配对语义：EventToolCall 是**执行前**的请求事件（参数完整、副作用
// 未施加），EventToolResult 是执行后的收口事件（outcome + 结果内容）——两侧
// 用 call_id 配对。宿主（bianque 批669 面2）把这对事件映射到 agentrun 同名
// 事件词表，SSE 工具卡即获得与既有路径相同的「卡创建（含参数）→ 卡收口
// （含结果）」形态；执行前后的发射点在同一顺序代码段内，崩溃窗口的两端
// 各自自洽（与「回填与提交同段」同一纪律）。
const (
	EventRoundStart   = "agent.round_start"
	EventContentDelta = "agent.content_delta"
	EventToolCall     = "agent.tool_call"
	EventToolResult   = "agent.tool_result"
	EventRoundEnd     = "agent.round_end"
	EventSessionState = "agent.session_status"
)

// 工具结果 outcome 取值（EventToolResult payload 的 outcome 键）：执行面
// 复用 pipeline.Kind 词表（applied/replayed/uncertain/refused/failed），
// 审批闸拒绝为 "approval_denied"、额度闸拒绝为 "budget_denied"
// （副作用未施加的专用收口值）。

// Config 装配一个循环。Model/Store/Tools 缺一即装配期编程错误。
type Config struct {
	// Model 供应商中立的模型调用面（必填）。
	Model chat.Model
	// Tools 工具施加管线（必填）。
	Tools *pipeline.Pipeline
	// Store 进度快照存储（必填；恢复点与历史走这里）。
	Store checkpoint.StoreCAS
	// Emitter 事件发射面；nil 时用 Bus（可再 nil = 完全不出事件）。
	Emitter Emitter
	// Bus embedded 形态的默认事件面（Emitter 为 nil 时生效）。
	Bus *eventbus.Bus
	// DeltaSink 流式增量的**宿主通道**（可选；nil = 走既有 Bus/丢弃逻辑）。
	//
	// 为什么需要它（#61）：Joint 形态下增量「只广播不落事件行」，而 cluster
	// 的 worker loop 没有本进程 Bus（跨副本真相面是 PG 事件面）⇒ 增量在
	// 集群形态整体丢失，宿主只能拿到 Result.Final 整段回传。挂上 DeltaSink
	// 后 emitDelta 单出口调用它——**跨副本传输（PG 流表 / NATS / …）归
	// 宿主选**，runtime 不绑定；设了它即不再走 Bus，避免同一片双发。
	DeltaSink func(ctx context.Context, sessionID string, payload map[string]any)
	// Budget 回合/工具额度。零值 = 全部不限。
	Budget roundguard.Budget
	// System 可选系统提示（新会话的第一条消息）。
	System string
	// NewID 工具调用 ID 铸造器；nil = 默认（crypto/rand + 进程内回退）。
	NewID func() string
	// ForceFinalPrompt 预算用尽时注入的强制收尾提示词，宿主注入（i18n/调口径
	// 的接缝）；空值 = 缺省文案（issue #3：提示词是领域概念，不硬编码在 loop 层）。
	ForceFinalPrompt string
	// OnEmitError 事件发射失败的宿主回调；nil = 只计数不回调。发射失败从此
	// 不再静默吞（issue #2 可观测面：孤儿事件/终态事件丢失从此可见）。
	OnEmitError func(err error)
	// ApprovalGate 工具执行前的人工审批闸（issue #4：仅对声明了
	// pipeline.Tool.NeedsApproval 的工具生效）。三态决策：
	// ApprovalApprove ⇒ 直通执行；ApprovalDeny ⇒ 副作用不施加、拒绝以工具
	// 观察回喂模型（可自行改道）；ApprovalSuspend ⇒ 提交 awaiting 快照后
	// Run 返回（PendingCallID 携带挂起调用），宿主离线收集决策后经
	// Approve(callID, approved) 落决策续跑。err ≠ nil ⇒ fail-closed 本轮
	// 失败上抛（闸失败=无法证明获准）。同步等待由宿主在闸内实现，ctx 超时
	// 仍归循环管。
	//
	// ⚠️ **nil 不是「放行」**：若注册的工具里有声明 NeedsApproval 的，
	// 而这里没装配闸 ⇒ New 直接报错（fail-closed）。否则「审批闸暂时
	// 没接上」会被当成「无需审批」而让副作用直接施加——那是安全缺陷，
	// 不是配置便利。
	ApprovalGate ApprovalGateFunc
	// Joint 快照+事件单事务提交面（issue #2 主体：事件行与快照行同生共死
	// ——孤儿事件/终态事件丢失的崩溃窗口结构闭合）。非 nil 时 emit 改为
	// 累计、commit 改为联合提交（提交成功后统一广播，广播失败只计数）；
	// nil = 两步旧路径（现状语义，向后兼容）。
	Joint JointCommitter
	// Journal 工具调用账本（可选；nil = 不落账本）。
	//
	// 装上它，循环获得「崩溃后按账本续跑」的能力：执行前把调用身份
	// （callID + 工具名 + 参数）落到账本，恢复时按账本续跑，**不再问模型要
	// 那次调用**。nil = 退化为旧语义（历史快照单独保证幂等键；崩溃后模型重
	// 新生成调用 ⇒ 同一业务动作可能被再施加一次）。
	Journal invocation.Store
	// Reconcile 账目处于「结果未知」时的裁决钩子（可选；nil = 只报告不裁决）。
	//
	// 判据归内核（invocation.Recovery 判「要做什么」），**怎么裁决**是宿主的
	// 事：远端到底生效没有，只有宿主知道。钩子返回 applied（已生效，附结果）
	// 或 executing（未生效，可重做）；其它返回值一律判红。
	Reconcile func(ctx context.Context, sessionID string, e invocation.Entry) (invocation.State, []byte, error)
	// Control 会话控制面读取接缝（可选；nil = 不接控制面，行为与旧版一致）。
	//
	// 非 nil 时，Run/Resume 在安全点（已提交快照的步骤边界）Poll 控制信号：
	// Cancel ⇒ 提交 cancelled 终态；Pause ⇒ 提交 running 安全点并返回
	// Paused；Steer/Queue ⇒ 注入一条用户消息后继续。队列消费的幂等由快照
	// 的 control_consumed 集合兜底（见 fieldControlConsumed）。
	Control Control
	// OutputValidator 终答校验（可选；nil = 不校验）。
	//
	// 只在模型给出**终答**（本轮没有工具调用）时调用；返回值非 nil ⇒ 本次
	// 按 failed 收场（结果内容不当作 succeeded），错误上抛。结构化输出/契约
	// 校验归宿主，本包只负责「不合规不当成功」这条判据。
	OutputValidator func(ctx context.Context, content string) error
	// Executor 执行体身份（可选；宿主词形，如 worker 槽 / 外部执行器 ID）。
	// 非空时注进每个事件载荷的 executor 键——Trace 回答「谁执行的」的锚点。
	Executor string
	// Machine 执行机身份（可选；副本/远程机器 ID）。非空时注进 machine 键。
	Machine string
	// SelectionReason 为什么选这个执行器（宿主词形；可空）。非空时注进
	// selection_reason 键——Trace 九问「为何选它」的回答。
	SelectionReason string
}

// Result 一次 Run 的结果。
type Result struct {
	// RunID 本次执行的身份（装配层铸造，随事件面 payload 的 run_id 出去
	// ——Trace 层级 Session→Run 的锚点，issue #42）。未真正执行的返回
	//（挂起态短路）为空：没有执行就没有身份。
	RunID string
	// Status contract 状态词表（succeeded / failed / timed_out）。
	Status string
	// Final 终答文本（Status=succeeded 时有值）。
	Final string
	// Rounds 实际回合数（模型调用次数）。
	Rounds int
	// ToolCalls 实际工具调用次数。
	ToolCalls int
	// Uncertain 结果未知的 toolCallID（须先对账，禁止盲目重试）。
	Uncertain []string
	// EmitFailed 事件发射失败次数（checkpoint 已提交但事件未落库 = 孤儿事件
	// / 终态事件丢失的可观测面；恢复重跑须自行对账）。
	EmitFailed int
	// PendingCallID 挂起等审批的调用 ID（Status=waiting_approval 时有值；
	// Approve 落决策的锚点）。
	PendingCallID string
	// Paused 控制面在安全点收敛了暂停（Status 仍为 running——暂停是控制面
	// 事实，checkpoint 保留可恢复的 running 快照；用 Resume 继续）。
	Paused bool
	// ControlCommandID 触发本次暂停/取消的指令 ID（Paused / cancelled 时有效）。
	ControlCommandID string
	// ControlAckFailed 控制面 Ack 失败次数（队列/暂停/取消信号已进快照但
	// 控制面未收口；下一次 Poll 会重发同一 ID，按 control_consumed 去重）。
	ControlAckFailed int
}

// Loop 可恢复的回合循环。
//
// ★ **同一 Loop 的 Run/Approve 可以并发调用**（不同会话互不干扰）：
// 每次执行的可变状态（历史、已完成调用、预算用量、事件累计、快照序号）
// 全部收在本次执行的 runState 里，不存在跨执行共享的可变字段。
//
// 同一**会话**的并发 Run 仍由 kernel 的快照序号闸裁决：后到者拿到
// ErrStaleSeq（明确的拒绝），而不是把两个执行的事件混进同一笔快照。
type Loop struct {
	cfg       Config
	gate      *checkpoint.SeqGate
	committer *checkpoint.Committer
	fallback  atomic.Uint64
}

// runState 一次执行（Run 或 Approve）的局部状态。
//
// 为什么必须是局部而不是 Loop 的字段：Loop 是**可复用**的装配件（embedded
// 模板里就是一个进程级单例，HTTP 服务并行处理请求时它被并发调用）。把它
// 挂在 Loop 上 ⇒ 两个会话的事件、序号、用量互相串扰——跨会话的事件被并进
// 别人的事务、序号回退导致提交被判陈旧。
//
// 局部化的附带收益：本次执行失败时，未提交的待发事件随状态一起消失，
// 不会滞留在 Loop 里污染下一次执行（Joint 模式下尤其致命：那批事件会被
// 下一轮连同别的会话一起提交）。
type runState struct {
	sessionID string
	// runID 本次执行的身份（每次 Run/Approve 铸造一次；emit 把它注进每个
	// 事件 payload——Trace 按它切分 Session→Run 层级，issue #42）。
	runID    string
	messages []chat.Message
	done     []string
	used     roundguard.Used
	res      *Result
	// pendings Joint 模式的事件累计面（emit 构造后不发送，随下一次快照
	// 提交原子落库）。
	pendings []eventbus.Event
	// seq 本次执行的快照序号游标（**按会话隔离**：从该会话已落库的快照
	// 续起；不与其他会话共享，避免跨会话回退）。
	seq uint64
	// controlConsumed 已注入历史的控制信号 ID（随快照 Fields 持久化）。
	controlConsumed map[string]bool
}

// New 装配循环（装配期校验，fail fast）。
func New(cfg Config) (*Loop, error) {
	if cfg.Model == nil {
		return nil, errors.New("循环缺模型面（nil Model = 没有回合的另一端）")
	}
	if cfg.Tools == nil {
		return nil, errors.New("循环缺工具管线（nil Tools = 模型请求工具无人拦）")
	}
	if cfg.Store == nil {
		return nil, errors.New("循环缺进度快照存储（nil Store = 中断不可恢复）")
	}
	if err := cfg.Budget.Validate(); err != nil {
		return nil, errors.Wrap(err, "回合预算非法（负额度不许静默降级为不限）")
	}
	// 审批闸的 fail-closed 装配判定：有工具声明了执行前人工审批，却没有装配
	// 审批闸 ⇒ 装配失败。nil 闸**不等于放行**——那会让「审批服务没接上」
	// 静默变成「无需审批」，副作用直接施加。
	if req := cfg.Tools.ApprovalRequired(); len(req) > 0 && cfg.ApprovalGate == nil {
		return nil, errors.Newf("工具声明了执行前人工审批却没有装配审批闸（审批会被绕过）: %s",
			strings.Join(req, ","))
	}
	if cfg.Emitter == nil && cfg.Bus != nil {
		cfg.Emitter = eventutil.BusEmitter{Bus: cfg.Bus}
	}
	l := &Loop{cfg: cfg, gate: checkpoint.NewSeqGate()}
	l.committer = checkpoint.NewCommitter(l.gate, cfg.Store)
	return l, nil
}

// Run 执行（或续跑）一个会话回合链。
//
// sessionID 是快照 RunID：同一 sessionID 的多次 Run 共享历史——进程重启后
// 用同一 ID 再 Run 即恢复。user 是本次的用户输入（追加到历史尾部）。
func (l *Loop) Run(ctx context.Context, sessionID, user string) (*Result, error) {
	return l.start(ctx, sessionID, &user)
}

// Resume 从最后一次已提交快照继续，**不追加用户消息**。
//
// 只在该会话已被控制面 Pause 收敛、且宿主已投递并接受 Resume 指令后调用；
// 控制面尚未解除暂停时 preflight 会再看一次暂停信号并返回 Paused。
func (l *Loop) Resume(ctx context.Context, sessionID string) (*Result, error) {
	return l.start(ctx, sessionID, nil)
}

// start Run/Resume 的共同入口：恢复点 → 控制面 preflight → 追加用户消息
// （仅 Run）→ 主驱动。控制面 preflight 在账本续跑之前：已暂停/已取消的
// 会话不该先补施加崩溃窗口里的工具副作用。
func (l *Loop) start(ctx context.Context, sessionID string, user *string) (*Result, error) {
	// 回灌序号基线：进程内单调闸重启后是空的，不回灌则陈旧快照能盖掉新进度。
	if err := l.committer.SeedFromStore(ctx, sessionID); err != nil {
		return nil, errors.Wrap(err, "回灌快照序号基线失败", "session", sessionID)
	}
	snap, messages, done, consumed, err := l.loadHistory(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	st := newRunState(sessionID, l.newRunID(), messages, done, consumed, snap)
	// 挂起中的会话 Run 短路：awaiting 状态下模型协议上不接受「assistant
	// 工具请求悬而未决」的历史继续对话——先走 Approve 落决策再续跑。
	// 例外：控制面已取消 ⇒ 取消封口优先于等待审批（不再接受任何新输入）。
	if snap != nil && snap.Status == StatusAwaitingApproval {
		if cancelled, err := l.controlCancelled(ctx, st); err != nil {
			return st.res, err
		} else if cancelled {
			return st.res, nil
		}
		return &Result{Status: StatusAwaitingApproval, PendingCallID: pendingCallID(messages)}, nil
	}
	// Resume 不得续跑已经终局的快照（重开是 Reopen 的事，不是 Resume）。
	if user == nil && snap != nil && contract.IsTerminalStatus(snap.Status) {
		return &Result{Status: snap.Status}, nil
	}
	// Run 撞上暂停收敛点：不追加新用户消息（否则恢复时会重复输入），
	// 要求宿主走 Resume。控制面状态丢失时这条仍能兜住；但取消优先于暂停。
	if user != nil && IsPausedSnapshot(snap) {
		if cancelled, err := l.controlCancelled(ctx, st); err != nil {
			return st.res, err
		} else if cancelled {
			return st.res, nil
		}
		return &Result{Status: contract.StatusRunning, Paused: true}, nil
	}
	// Run 只 preflight 取消：暂停要让新输入先落进安全点快照再收敛，否则
	// 这条输入会丢。Resume 不追加输入，暂停信号直接短路。
	if stopped, err := l.controlPreflight(ctx, st, user == nil); err != nil {
		return st.res, err
	} else if stopped {
		return st.res, nil
	}
	// 账本模式：先按账本续跑未完成的调用，再谈下一轮。
	//
	// ★ 顺序是**协议要求**：历史里有未答复的工具调用时，模型协议不接受把它
	//   悬着继续对话（下一轮模型看到的是「assistant 要了工具但没有结果」）。
	//   先续跑 ⇒ 历史自洽，再让模型接着说。
	//
	// 挂起等审批的会话在上面已短路（不能替宿主把没批的调用执行掉）。
	if l.cfg.Journal != nil {
		if err := l.resumePending(ctx, st); err != nil {
			return st.res, err
		}
	}
	if user != nil {
		st.messages = append(st.messages, chat.Message{Role: chat.RoleUser, Content: *user})
	}
	return l.drive(ctx, st)
}

// newRunState 建一次执行的局部状态。snap 为 nil = 首次执行（序号从 0 起）。
func newRunState(sessionID, runID string, messages []chat.Message, done, consumed []string, snap *checkpoint.Snapshot) *runState {
	consumedSet := make(map[string]bool, len(consumed))
	for _, id := range consumed {
		consumedSet[id] = true
	}
	st := &runState{
		sessionID:       sessionID,
		runID:           runID,
		messages:        messages,
		done:            done,
		used:            roundguard.Used{Tools: map[string]int{}},
		res:             &Result{Status: contract.StatusRunning, RunID: runID},
		controlConsumed: consumedSet,
	}
	if snap != nil {
		st.seq = snap.Seq
	}
	return st
}

// drive 主回合驱动循环：预算闸 → 模型调用 → 审批闸 → 工具施加 → 快照提交。
// Run 与 Approve 共享这一条路径（单源，禁复制漂移）。
func (l *Loop) drive(ctx context.Context, st *runState) (*Result, error) {
	forced := false // 收尾轮标记：预算用尽后给模型的最后一次机会

	for {
		if stop, err := l.controlAtSafePoint(ctx, st); err != nil {
			return st.res, err
		} else if stop {
			return st.res, nil
		}
		if !forced {
			v := roundguard.CheckRounds(l.cfg.Budget, st.used)
			if !v.Allowed {
				if l.cfg.Budget.EffectivePolicy() == roundguard.PolicyForceFinal {
					forced = true
					st.messages = append(st.messages, chat.Message{
						Role:    chat.RoleUser,
						Content: l.forceFinalPrompt(),
					})
				} else {
					st.res.Status = contract.StatusTimedOut
					break
				}
			}
		}

		req := chat.ChatRequest{
			Messages: append([]chat.Message(nil), st.messages...),
			Tools:    l.cfg.Tools.Specs(),
		}
		// 流式旁路：模型支持时逐片回调 → content_delta 事件。
		//
		// 挂载条件：**有观测面**（Emitter 非 nil）**或**有联合提交面（Joint
		// 非 nil）——后者此前不挂 ⇒ 事件随快照落库的形态（standalone / cluster）
		// 里流式增量静默消失（issue #11 的遗留缺口）。
		if l.cfg.Emitter != nil || l.cfg.Joint != nil {
			req.OnDelta = func(d chat.Delta) {
				l.emitDelta(ctx, st, deltaPayload(d))
			}
		}
		resp, err := l.cfg.Model.Chat(ctx, req)
		if err != nil {
			// 失败原因进事件面（issue #42：「哪次模型调用失败」「为什么 failed」
			// 要可回答）：发 session_status{failed, error} 并落终态快照——
			// Joint 形态下状态事件随快照单事务落库。ctx 已取消时不提交：
			// 取消是「留待恢复」不是终态（提交也必然失败，省一次无谓写）。
			//
			// Result 自述口径与事件/快照对齐（issue #130）：事件说 failed、
			// 快照说 failed，Result 不得还自述 running——三处口径必须一张皮，
			// 否则以 res.Status 为准的调用方（事件监听侧、Result 聚合侧、
			// 测试断言侧）拿到的是一份「自述 running」的失败结果。
			st.res.Status = contract.StatusFailed
			l.emit(ctx, st, EventSessionState, map[string]any{
				"status": contract.StatusFailed, "error": err.Error(),
			})
			if ctx.Err() == nil {
				if cerr := l.commit(ctx, st, contract.StatusFailed); cerr != nil {
					err = errors.Append(err, errors.Wrap(cerr, "失败状态落库失败"))
				}
			}
			// ctx 取消/超时上抛：快照已持久化，下次同 sessionID 再 Run 即恢复。
			return st.res, errors.Wrap(err, "模型调用失败", "session", st.sessionID)
		}
		st.used.Rounds++
		st.res.Rounds = st.used.Rounds

		// ID 铸造先于入历史：assistant 消息里的 ID 与 pipeline 幂等键同源。
		calls := make([]chat.ToolCall, len(resp.ToolCalls))
		copy(calls, resp.ToolCalls)
		for i := range calls {
			if calls[i].ID == "" {
				calls[i].ID = l.newID()
			}
		}
		st.messages = append(st.messages, chat.Message{
			Role:      chat.RoleAssistant,
			Content:   resp.Content,
			ToolCalls: calls,
		})
		roundPayload := map[string]any{
			"round": st.used.Rounds, "tool_calls": len(calls),
		}
		// 计量随轮事件出面（模型/适配层上报了才有）——Trace 聚合 Token/成本。
		if resp.Usage != nil {
			roundPayload["usage"] = map[string]any{
				"prompt_tokens":     resp.Usage.PromptTokens,
				"completion_tokens": resp.Usage.CompletionTokens,
				"total_tokens":      resp.Usage.TotalTokens,
			}
		}
		l.emit(ctx, st, EventRoundStart, roundPayload)

		// 账本模式：**先落账、后提交历史**。
		//
		// 顺序有讲究：**账本先、历史后**。
		//
		//   - 账本先：身份（callID + 工具名 + 参数）先落在账上 ⇒ 崩溃后恢复
		//     按账本续跑，**不问模型要那次调用** ⇒ 幂等键不变 ⇒ 闸认得出是
		//     同一次动作 ⇒ 同一业务动作不会被再施加一遍。
		//   - 历史先：崩溃时历史里没有那次请求 ⇒ 模型重新生成 ⇒ 新 callID ⇒
		//     同一业务动作再施加一遍——那正是账本要封的窗口。
		//
		// 这个顺序还保证一条不变量：**凡是进了历史的调用，账上必有** ⇒ 恢复
		// 的工作清单可以完全由账本驱动（账本领先历史的那一段只有账本知道）。
		//
		// 只在**账本模式**下多提交一次快照；未装账本时快照节奏与旧版一致。
		if l.cfg.Journal != nil && len(calls) > 0 {
			for _, call := range calls {
				if err := l.journalPlan(ctx, st.sessionID, call); err != nil {
					return st.res, err
				}
			}
			if err := l.commit(ctx, st, contract.StatusRunning); err != nil {
				return st.res, err
			}
		}

		if len(calls) == 0 {
			if l.cfg.OutputValidator != nil {
				if err := l.cfg.OutputValidator(ctx, resp.Content); err != nil {
					st.res.Status = contract.StatusFailed
					l.emit(ctx, st, EventSessionState, map[string]any{
						"status": contract.StatusFailed,
						"error":  "输出不符合契约: " + err.Error(),
					})
					if cerr := l.commit(ctx, st, contract.StatusFailed); cerr != nil {
						err = errors.Append(err, errors.Wrap(cerr, "失败状态落库失败"))
					}
					return st.res, errors.Wrap(err, "模型输出不符合契约", "session", st.sessionID)
				}
			}
			st.res.Status = contract.StatusSucceeded
			st.res.Final = resp.Content
			break
		}
		if forced {
			// 收尾轮仍请求工具：额度口径到此为止，不再放行。
			st.res.Status = contract.StatusTimedOut
			// 额度用尽不是「对话到一半」：本轮 assistant 请求已在历史里，
			// 工具结果必须补齐（否则终态快照是一份「半截历史」，ADR-0004
			// 判它异常 ⇒ 恢复时 verifyHistory fail-closed 拒绝 ⇒ 同一
			// sessionID 再也跑不起来——一次**正常**的预算事件把会话判死）。
			if err := l.closeBudgetDenied(ctx, st, calls); err != nil {
				return st.res, err
			}
			break
		}

		stopped := false
		for _, call := range calls {
			if v := roundguard.CheckToolCalls(l.cfg.Budget, st.used); !v.Allowed {
				st.res.Status = contract.StatusTimedOut
				stopped = true
				break
			}
			if v := roundguard.CheckTool(l.cfg.Budget, st.used, call.Name); !v.Allowed {
				st.res.Status = contract.StatusTimedOut
				stopped = true
				break
			}
			// 执行前人工审批闸（issue #4）：只闸声明了 NeedsApproval 的工具。
			if l.cfg.ApprovalGate != nil && l.cfg.Tools.NeedsApproval(call.Name) {
				decision, err := l.cfg.ApprovalGate(ctx, st.sessionID, call)
				if err != nil {
					// fail-closed：闸失败=无法证明获准，副作用不施加。
					//
					// 失败原因进事件面（issue #42），但**不提交快照**：本轮
					// assistant 请求已在历史里、答复缺失——中途失败遵循
					// 「最后干净快照为恢复点」的崩溃窗口原则，提交只会写下
					// 一份会被 verifyHistory 判篡改的历史（会话被写死）。
					// Joint 形态下该事件随本次返回不落库（与其它中途失败同
					// 口径）；宿主拿得到的是返回的错误本身。
					//
					// Result 自述口径与事件对齐（issue #130）：事件说 failed，
					// Result 就得说 failed（与模型失败路径、输出契约失败
					// 路径同口径——三处一张皮，不留「自述 running」的缝）。
					st.res.Status = contract.StatusFailed
					l.emit(ctx, st, EventSessionState, map[string]any{
						"status": contract.StatusFailed,
						"error":  "审批闸失败: " + err.Error(),
					})
					return st.res, errors.Wrap(err, "审批闸失败", "session", st.sessionID, "tool", call.Name)
				}
				switch decision {
				case ApprovalApprove:
					// 批准：直通执行（账目记「已获批准」——审批闸的判决留痕）。
					if err := l.journalAdvance(ctx, st.sessionID, call.ID,
						invocation.StateApproved, invocation.Update{}); err != nil {
						return st.res, err
					}
				case ApprovalDeny:
					// 拒绝以工具观察回喂：模型可自行改道；副作用未施加。
					// 账目收口：rejected = **审批闸**判的「确定未施加」（终态）。
					if err := l.journalAdvance(ctx, st.sessionID, call.ID,
						invocation.StateRejected,
						invocation.Update{Reason: denyObservation()}); err != nil {
						return st.res, err
					}
					st.messages = append(st.messages, chat.Message{
						Role:       chat.RoleTool,
						Content:    denyObservation(),
						ToolCallID: call.ID,
					})
					st.done = append(st.done, call.ID)
					l.emit(ctx, st, EventToolResult, map[string]any{
						"call_id": call.ID, "tool": call.Name,
						"outcome": "approval_denied", "content": denyObservation(),
					})
					continue
				default:
					// 挂起（ApprovalSuspend；未知决策值同义——保守挂起）：
					// 提交 awaiting 快照后返回，宿主稍后经 Approve 落决策。
					st.res.Status = StatusAwaitingApproval
					st.res.PendingCallID = call.ID
					// 事件先于提交：Joint 形态事件随快照单事务落库（挂在
					// 提交之后 = 永远等不到下一次提交，事件必丢）。
					// pending_call_id 进载荷：Trace 要能回答「为什么暂停」
					//（issue #42 问 6）。
					l.emit(ctx, st, EventSessionState, map[string]any{
						"status": st.res.Status, "pending_call_id": call.ID,
					})
					if err := l.commit(ctx, st, st.res.Status); err != nil {
						return st.res, err
					}
					return st.res, nil
				}
			}
			// 执行前请求事件：参数完整、副作用未施加（观测面在卡创建时即拿到
			// 参数；与收口事件以 call_id 配对）。
			l.emit(ctx, st, EventToolCall, map[string]any{
				"call_id": call.ID, "tool": call.Name, "args": call.Arguments,
			})
			// 执行（账本推进三步 + 工具施加 + 回填/事件单源见 journal.go executeCall）。
			if err := l.executeCall(ctx, st, call); err != nil {
				return st.res, err
			}
			// 回填与提交在同一段顺序代码里：崩溃窗口的两端各自自洽。
			if err := l.commit(ctx, st, contract.StatusRunning); err != nil {
				return st.res, err
			}
			// 结果已回填进历史 ⇒ 账目收口（applied → result_recorded，终态）。
			if err := l.journalFinish(ctx, st.sessionID, call.ID); err != nil {
				return st.res, err
			}
		}
		if stopped {
			// 中段截停与 forced 同口径：被额度拦下的调用（以及本轮它后面
			// 那几次）没有工具结果 ⇒ 同样补一条「未施加」的回填，历史才自洽。
			if err := l.closeBudgetDenied(ctx, st, calls); err != nil {
				return st.res, err
			}
			break
		}
	}

	// 终态事件先于终态提交构造（Joint 模式下随快照原子落库；两步模式下
	// 崩溃窗口从「终态事件丢失」换为「可对账的重复」——重复好于丢）。
	l.emit(ctx, st, EventSessionState, map[string]any{"status": st.res.Status})
	if err := l.commit(ctx, st, st.res.Status); err != nil {
		return st.res, err
	}
	return st.res, nil
}

// closeBudgetDenied 把本轮**未答复**的工具调用收口：补一条「未施加」的
// 工具结果回填（历史自洽），并在账本模式下把该调用收口为终态（确定未
// 施加）。
//
// 为什么收场路径必须收口（issue #118）：
//
//   - 本包的核心契约是「助手回合与工具结果**一起提交**」——ADR-0004 说
//     得更硬：历史要么完整要么没有这一段，中间态 fail-closed 报错不猜。
//     额度用尽时 break 出去，assistant 请求已在历史里、工具结果却缺席 ⇒
//     提交下去的是一份「半截历史」⇒ 恢复时 verifyHistory 判它篡改 ⇒
//     **同一 sessionID 再也跑不起来**（一次**正常**的预算事件把会话判死，
//     且没有自救入口）。
//   - 账本模式：账目若停在 planned，恢复时会被当成「还没执行」而照常施加
//     ——被额度明确拒绝的副作用在下一轮被施加（issue #119）。收口成终态
//     后恢复路径跳过它，账目与历史同口径（「未施加」如实回喂）。
//
// 「未答复」的判据是 st.done（已回填过结果的调用 ID 集合）——本轮已执行
// 的调用不动，只补缺席的那些。
func (l *Loop) closeBudgetDenied(ctx context.Context, st *runState, calls []chat.ToolCall) error {
	for _, call := range calls {
		if slices.Contains(st.done, call.ID) {
			continue // 本轮已答复（前面几次已执行并回填）：不动
		}
		st.messages = append(st.messages, chat.Message{
			Role:       chat.RoleTool,
			Content:    budgetDeniedObservation(),
			ToolCallID: call.ID,
		})
		st.done = append(st.done, call.ID)
		// 账目收口：确定未施加（终态）⇒ 恢复时不会被当成「还没执行」。
		if err := l.journalReject(ctx, st.sessionID, call.ID, budgetDeniedObservation()); err != nil {
			return err
		}
		l.emit(ctx, st, EventToolResult, map[string]any{
			"call_id": call.ID, "tool": call.Name,
			"outcome": "budget_denied", "content": budgetDeniedObservation(),
			"bytes": len(budgetDeniedObservation()),
		})
	}
	return nil
}
