package cluster

import (
	"context"
	"sync"
	"strconv"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/stringx"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"
	kw "github.com/yi-nology/goagent-kernel/worker"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/observe"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// executor 一个执行工位：独占一个 agentloop.Loop（同一 Loop 的 Run 不得并发）。
type executor struct {
	id   string
	loop *agentloop.Loop
}

// execEnv 执行路径的共享依赖面：进程内 worker（Cluster）与跨网段执行机
// （RemoteExecutor）跑**同一段**执行纪律——认领判据、租约会话、收场同事务。
// 纪律只写一份：第二份必然漂移（与 kernel 判据单点的理由同源）。
type execEnv struct {
	store *pgstore.Store
	// board 任务板（接口面 = kernel taskboard.RenewingBoard）。
	//
	// 为什么接口化：认领面是 worker 最容易「静默失败」的地方（issue #127），
	// 具体类型没法在仓内注入 fake 证明观测出口真的被调。
	board taskboard.RenewingBoard
	// finisher 结果收场面（写结果事件 + 完成任务，同一事务）。
	finisher          resultFinisher
	leaseTTL          time.Duration
	leaseRenewTimeout time.Duration
	gateIdentity      func(ctx context.Context, t taskboard.Task) context.Context
	// control 会话控制面（可选；nil = 不接控制面，暂停/取消不可用）。
	control agentloop.Control
	// matchTask 拉取式能力匹配（可选；nil = 全部接单）。返回 false 的任务
	// 跳过，留给能匹配的执行机。
	matchTask func(ctx context.Context, t taskboard.Task) bool
	// takeoverGate 失联接管前的对账闸（可选；nil = 不设闸）。过期租约的
	// 任务先过此闸；false/error 都按「不接管」处理（fail-closed）。
	takeoverGate func(ctx context.Context, t taskboard.Task) bool
	// quota 跨副本配额原语（可选；nil = 不记账）。
	quota         scheduling.QuotaStore
	quotaResource string
	quotaAmount   int64
	quotaTTL      time.Duration
	quotaOwner    string
	// 租户维度（runtime#179）：租户限流上限、拒绝观测、公平消费欠账
	//（副本本地计数，进程内互斥保护）。
	tenantQuotaLimit func(tenant string) int64
	onQuotaRejected  func(task taskboard.Task, tenant string, reason QuotaRejectReason)
	tenantFair       bool
	tenantMu         sync.Mutex
	tenantServed     map[string]uint64
	// workerErrors 失败观测出口 + 节流器（可选；nil = 不观测）。
	//
	// 口径：worker 路径上被吞掉的失败（任务板 List 失败、结果收场 Finish
	// 失败）在此上报——它们不产生事件，而 Observer 只看事件面 ⇒ 集群集体
	// 空转 / 某任务跨副本无限重试时从外部不可诊断（issue #127）。
	workerErrors *workerErrorSink
}

// execEnvOpts 两形态装配 execEnv 的入参面（Cluster.New 与 NewRemoteExecutor
// 同一份；执行面新增字段时装配点只改这里，两处调用方零漂移）。
type execEnvOpts struct {
	store             *pgstore.Store
	board             taskboard.RenewingBoard
	leaseTTL          time.Duration
	leaseRenewTimeout time.Duration
	gateIdentity      func(ctx context.Context, t taskboard.Task) context.Context
	control           agentloop.Control
	// reconcileTakeover 失联接管前的宿主对账钩子（原始形态；newExecEnv 内
	// 统一收成布尔闸）。
	reconcileTakeover func(context.Context, taskboard.Task) (bool, error)
	quota             scheduling.QuotaStore
	quotaResource     string
	quotaAmount       int64
	quotaTTL          time.Duration
	quotaOwner        string
	tenantQuotaLimit  func(tenant string) int64
	onQuotaRejected   func(task taskboard.Task, tenant string, reason QuotaRejectReason)
	tenantFair        bool
	onWorkerError     func(err error, phase string)
}

// newExecEnv 装配执行路径的共享依赖面：finisher 与 store 同源（结果收场
// 走联合提交），对账钩子统一经 takeoverGate 收成布尔闸——两形态的装配
// 纪律只写一份。
func newExecEnv(o execEnvOpts) *execEnv {
	return &execEnv{
		store:             o.store,
		board:             o.board,
		finisher:          o.store,
		leaseTTL:          o.leaseTTL,
		leaseRenewTimeout: o.leaseRenewTimeout,
		gateIdentity:      o.gateIdentity,
		control:           o.control,
		takeoverGate:      takeoverGate(o.reconcileTakeover),
		quota:             o.quota,
		quotaResource:     o.quotaResource,
		quotaAmount:       o.quotaAmount,
		quotaTTL:          o.quotaTTL,
		quotaOwner:        o.quotaOwner,
		tenantQuotaLimit:  o.tenantQuotaLimit,
		onQuotaRejected:   o.onQuotaRejected,
		tenantFair:        o.tenantFair,
		tenantServed:      map[string]uint64{},
		workerErrors:      newWorkerErrorSink(o.onWorkerError, workerErrorBackoff),
	}
}

// loopSpec 回合循环的装配载荷（宿主注入面；Cluster.Config 与 RemoteConfig
// 同名同义的字段收进这里，装配点只写一份）。
type loopSpec struct {
	model           chat.Model
	system          string
	budget          roundguard.Budget
	approvalGate    agentloop.ApprovalGateFunc
	deltaSink       func(ctx context.Context, sessionID string, payload map[string]any)
	control         agentloop.Control
	outputValidator func(ctx context.Context, content string) error
	executor        string
	machine         string
	selectionReason string
}

// loopSpec 汇总宿主注入面（Start 的 worker 槽与 Approve 的临时执行器同一份）。
func (c *Cluster) loopSpec() loopSpec {
	executor := c.cfg.Executor
	if executor == "" {
		executor = string(c.agentID) + "/approve"
	}
	machine := c.cfg.Machine
	if machine == "" {
		machine = string(c.agentID)
	}
	return loopSpec{
		model:           c.cfg.Model,
		system:          c.cfg.System,
		budget:          c.cfg.Budget,
		approvalGate:    c.cfg.ApprovalGate,
		deltaSink:       c.cfg.DeltaSink,
		control:         c.cfg.Control,
		outputValidator: c.cfg.OutputValidator,
		executor:        executor,
		machine:         machine,
		selectionReason: c.cfg.SelectionReason,
	}
}

// newExecLoop 装配一个执行槽的回合循环（每槽一个 Loop：Loop 的快照序号是
// 进程内单调游标，共用即串扰）。Joint=c.store ⇒ 事件随快照单事务落 PG
// （issue #9：孤儿事件/终态事件丢失的崩溃窗口结构闭合）；账本与 Joint 同源
// pgstore（#62）：崩溃窗口恢复按账本同 callID 续跑、幂等键不漂移。
// Emitter 不设：pgEmitter 的落库职责由联合提交承担（观测侧从 PG 事件面
// 统一转发，语义不变）。
func newExecLoop(store *pgstore.Store, pipe *pipeline.Pipeline, s loopSpec) (*agentloop.Loop, error) {
	return agentloop.New(agentloop.Config{
		Model:           s.model,
		Tools:           pipe,
		Store:           store.Snapshots(),
		Joint:           store,
		Journal:         store.Journal(),
		Budget:          s.budget,
		System:          s.system,
		ApprovalGate:    s.approvalGate,
		DeltaSink:       s.deltaSink, // #61：增量交宿主通道（跨副本传输归宿主）
		Control:         s.control,
		OutputValidator: s.outputValidator,
		Executor:        s.executor,
		Machine:         s.machine,
		SelectionReason: s.selectionReason,
	})
}

// Start 启动 worker 池与事件转发器。
//
// worker 池 = 本副本的执行能力；**副本之间不共享内存**——协调全靠 PG
// 里的任务板（认领 + 租约 + 代次）与事件面。
func (c *Cluster) Start(ctx context.Context) error {
	if c.closed.Load() {
		return errors.New("cluster: 已关闭的实例不能启动")
	}
	if len(c.workers) > 0 {
		return errors.New("cluster: 已在运行（重复启动会起两套 worker 抢同一批任务）")
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel

	pipe, err := pipeline.New(c.store.Effects(), c.cfg.SideEffectTTL, c.cfg.Tools)
	if err != nil {
		cancel()
		return errors.Wrap(err, "cluster: 装配工具管线失败")
	}
	spec := c.loopSpec()
	for i := 0; i < c.cfg.Workers; i++ {
		// 每 worker 一个 Loop（装配判据见 newExecLoop 注释）。
		workerID := string(c.agentID) + "/w" + strconv.Itoa(i)
		slotSpec := spec
		if c.cfg.Executor == "" {
			slotSpec.executor = workerID
		}
		loop, err := newExecLoop(c.store, pipe, slotSpec)
		if err != nil {
			cancel()
			return errors.Wrap(err, "cluster: 装配回合循环失败")
		}
		// w.id 是任务板的认领身份（必须每槽唯一）；slotSpec.executor 是
		// 观测身份（宿主可用 cfg.Executor 统一覆盖）。两者不能混用。
		w := &executor{id: workerID, loop: loop}
		c.workers = append(c.workers, w)
		c.wg.Add(1)
		c.workerWg.Add(1)
		async.GoSafeLabeled("cluster.worker", func() {
			defer c.wg.Done()
			defer c.workerWg.Done()
			c.runWorker(runCtx, w)
		})
	}

	// 宿主观测：订阅本地 bus（事件由下面的转发器统一灌入）。
	if c.cfg.Observer != nil {
		c.stop = observe.Attach(runCtx, c.bus, c.cfg.Observer)
	}

	// 事件转发器：把 PG 事件面（**全集群**的事件）搬到本地 bus，
	// 宿主的 Observer 只接一份——事件面是单一真相，不各副本各播一遍。
	c.wg.Add(1)
	async.GoSafeLabeled("cluster.forward_events", func() {
		defer c.wg.Done()
		c.forwardEvents(runCtx)
	})
	// 配额回收节拍：Quota 非 nil 时周期 SweepExpired（判据在 QuotaStore）。
	if c.cfg.Quota != nil {
		c.wg.Add(1)
		async.GoSafeLabeled("cluster.quota_sweeper", func() {
			defer c.wg.Done()
			RunQuotaSweeper(runCtx, c.cfg.Quota, c.cfg.QuotaSweepInterval, c.cfg.OnQuotaError)
		})
	}
	return nil
}

// runWorker 一个 worker 的执行循环：领任务 → 跑 → 回传结果 → 收场。
//
// 排空（CloseGraceful）判据在**认领前**与**认领后**各查一次：排空已开始
// ⇒ 不领新活；认领与排空竞争赢下来的那一单立刻归还（不当新活干）——
// 「停止接新任务」的窗口收到一次 List+Claim 往返内。
func (c *Cluster) runWorker(ctx context.Context, w *executor) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-c.drainCh:
			return
		default:
		}
		task, ok := c.claimNext(ctx, w)
		if !ok {
			if retry.Wait(ctx, c.cfg.PollInterval) != nil {
				return
			}
			continue
		}
		// 认领与排空竞争：排空已开始 ⇒ 归还刚领的这单（认领令牌在手；
		// 归还失败——已被接管等——无所谓，反正是不要这单了）。
		select {
		case <-c.drainCh:
			_ = c.board.Release(ctx, task.ID, task.Lease.Token)
			return
		default:
		}
		runClaimedTask(ctx, c.env, w.loop, task)
	}
}

// claimNext 领下一个可执行的任务（判据与单次 Claim 形态见 claimReadyTask）。
func (c *Cluster) claimNext(ctx context.Context, w *executor) (taskboard.Task, bool) {
	if c.cfg.ReadyBatch > 0 {
		return c.claimNextBatch(ctx, w)
	}
	return claimReadyTask(ctx, c.env, taskboard.AgentID(w.id), c.env.leaseTTL)
}

// claimNextBatch 批量领取形态（runtime#173，ReadyBatch > 0 时启用）：
// 一条 ClaimReady SQL 领一批就绪候选（就绪索引 + FOR UPDATE SKIP LOCKED），
// 宿主过滤在认领**之后**跑——落选的认领当场归还（认领/归还都是无副作用
// 的簿记动作，不会执行会话；挂起等审批的会话由此保持「少领一拍」的原口径，
// 只多一次认领+归还往返）。
//
// 过期接管的候选在本形态下**不过对账闸**——闸要求认领前问宿主，批量认领
// 做不到先问后领，故装配期拒绝两者并存（见 Config.ReadyBatch）。要闸的宿主
// 维持 ReadyBatch=0 的逐条路径。
func (c *Cluster) claimNextBatch(ctx context.Context, w *executor) (taskboard.Task, bool) {
	ready, ok := c.env.board.(taskboard.ReadyBoard)
	if !ok {
		// 装配面承诺之外的后备（Cluster.New 的板恒为 pgstore 实现，实现
		// 了 ReadyBoard）——真发生时按观测出口上报，不静默回落全量 List。
		c.env.reportWorkerError(errors.New("ReadyBatch 已配置但任务板未实现 ReadyBoard"), phaseWorkerList, "")
		return claimReadyTask(ctx, c.env, taskboard.AgentID(w.id), c.env.leaseTTL)
	}
	batch, err := ready.ClaimReady(ctx, taskboard.AgentID(w.id), c.cfg.ReadyBatch, taskboard.ClaimRequest{TTL: c.env.leaseTTL})
	if err != nil {
		c.env.reportWorkerError(err, phaseWorkerList, "")
		return taskboard.Task{}, false
	}
	if len(batch) == 0 {
		return taskboard.Task{}, false
	}
	// 租户公平序（可选 TenantFair）：候选按租户欠账排序消费，低频租户不被
	// 饿死（认领已在本副本名下，排序只决定消费顺序）。
	batch = c.env.orderTenantFair(batch)
	// 首个通过过滤的候选即本拍的任务；其余当场归还。
	for i := range batch {
		if c.batchCandidateRunnable(ctx, batch[i]) {
			for j := range batch {
				if j == i {
					continue
				}
				if rerr := c.env.board.Release(ctx, batch[j].ID, batch[j].Lease.Token); rerr != nil {
					// 归还失败 ≠ 丢任务：租约到期后自会回到就绪集（接管
					// 语义兜底），但这是被吞掉的失败，走观测出口。
					c.env.reportWorkerError(rerr, phaseWorkerRelease, string(batch[j].ID))
				}
			}
			return batch[i], true
		}
	}
	// 整批落选（全是挂起/暂停/不匹配）：全部归还，本拍收工。
	for j := range batch {
		if rerr := c.env.board.Release(ctx, batch[j].ID, batch[j].Lease.Token); rerr != nil {
			c.env.reportWorkerError(rerr, phaseWorkerRelease, string(batch[j].ID))
		}
	}
	return taskboard.Task{}, false
}

// batchCandidateRunnable 批量候选的宿主过滤（与逐条路径同一批判据，只是
// 执行时点从「认领前」移到「认领后、执行前」）：
//   - 挂起等审批（未被取消）不跑：等待决策是非终态但不推进的状态；
//   - 暂停收敛的会话不跑：等宿主投递 Resume 后控制面不再返回 Pause；
//   - 能力不匹配不跑：留给能匹配的执行机（认领已在本机名下，落选归还）。
func (c *Cluster) batchCandidateRunnable(ctx context.Context, t taskboard.Task) bool {
	if awaitingApproval(ctx, c.env.store, t.ID) && !cancelledSession(ctx, c.env.control, t.ID) {
		return false
	}
	if pausedSession(ctx, c.env.control, t.ID) {
		return false
	}
	if c.env.matchTask != nil && !c.env.matchTask(ctx, t) {
		return false
	}
	return true
}

// claimReadyTask 领下一个可执行的任务（进程内 worker 与远程执行机共用）。
//
// 认领用 kernel 的 taskboard 判据：Claim 原子（并发认领同一任务只有
// 一个赢家）、令牌与接管代次由存储铸造。被别人抢走（ErrTaken）不是错误
// ——下拍再来。
//
// **单次 Claim 形态**（runtime#24 方案 C①）：筛出第一个可领候选后只对它
// Claim 一次。列表量随任务数单调涨的 O(n) List 是另一层病灶（方案 C②：
// pgstore 实现 taskboard.ReadyBoard.ClaimReady 带就绪索引的单查询），
// 与本改动正交、另行排期（见 issue runtime#24 裁定）。
func claimReadyTask(ctx context.Context, env *execEnv, agent taskboard.AgentID, leaseTTL time.Duration) (taskboard.Task, bool) {
	tasks, err := env.board.List(ctx)
	if err != nil {
		// 读不到任务板 ⇒ 本拍无活可干（继续睡，下拍再来）。但这是**失败**
		// 不是「没任务」：PG 抖动时整个集群会集体空转，而这类失败不产生事件
		// ⇒ 只看事件面的 Observer 判不出「集群卡死」。按节流口径上报
		//（issue #127）；重试/接管判据不动（仍按原纪律下拍再来）。
		env.reportWorkerError(err, phaseWorkerList, "")
		return taskboard.Task{}, false
	}
	// 读到任务板 = 上一轮的读面失败已恢复 ⇒ 清零计数（下次失败立刻上报）。
	env.resetWorkerError(phaseWorkerList, "")
	now := time.Now()
	for _, t := range tasks {
		// 可认领判据用 kernel 的单点函数（taskboard.LeaseHeld）：
		// 终态不可领；**活持有**（claimed 且租约未过期）不可领；
		// open 与「租约已过期的 claimed」可领——后者正是崩溃接管的入口
		// （持有者进程死了，租约到期后任务必须能被别人接手，
		//  否则就是「永久占用」：任务再也动不了）。
		if t.State.Terminal() {
			continue
		}
		if taskboard.LeaseHeld(t, now) {
			continue
		}
		// 挂起等审批的会话不认领：等待决策是**非终态但不推进**的状态，
		// 若无脑重领会变成「Run → waiting → Release → Run」的空转风暴。
		// 判据读 checkpoint 真相（taskboard 状态词表没有 waiting 态，不新造）。
		if awaitingApproval(ctx, env.store, t.ID) && !cancelledSession(ctx, env.control, t.ID) {
			continue
		}
		// 暂停收敛的会话不认领：等宿主投递 Resume 后控制面不再返回 Pause，
		// 任务才重新可领（否则会 Run → Paused → Release → Run 空转）。
		if pausedSession(ctx, env.control, t.ID) {
			continue
		}
		// 拉取式能力/隔离/亲和匹配：本执行机不满足任务要求就跳过，留给
		// 能匹配的执行机（判据是 kernel runner.Match，本包不另写）。
		if env.matchTask != nil && !env.matchTask(ctx, t) {
			continue
		}
		// 失联接管前的宿主对账闸：过期租约的任务先问宿主「旧执行体是否
		// 仍在跑/是否已施加副作用」，判定不了就不接管。
		if t.State == taskboard.StateClaimed && !taskboard.LeaseHeld(t, now) && env.takeoverGate != nil {
			if !env.takeoverGate(ctx, t) {
				continue
			}
		}
		claimed, err := env.board.Claim(ctx, t.ID, agent, taskboard.ClaimRequest{TTL: leaseTTL})
		if err != nil {
			// ErrTaken = 别的副本抢到了；ErrNotFound/ErrTerminal = 状态已变。
			// **单次 Claim 形态**（runtime#24 方案 C①，对齐 kernel/worker.Loop）：
			// 不再逐个试后续候选——那会在竞争激烈时每拍打出 n 个 FOR UPDATE
			// 认领事务（认领风暴）；被抢说明竞争在场，本拍收工下拍再来。
			return taskboard.Task{}, false
		}
		return claimed, true
	}
	return taskboard.Task{}, false
}

// awaitingApproval 会话是否挂起等审批（读 checkpoint 真相）。
//
// 读不到快照（从未执行）⇒ 不挂起；读失败 ⇒ 视为挂起（fail-closed：宁可少领
// 一拍，也不把状态不明的任务再执行一遍）。
func awaitingApproval(ctx context.Context, store *pgstore.Store, id taskboard.TaskID) bool {
	snap, err := store.Snapshots().Load(ctx, string(id))
	if err != nil {
		return !errors.Is(err, checkpoint.ErrNotFound)
	}
	return snap.Status == contract.StatusWaitingApproval
}

// cancelledSession 会话是否已被控制面取消（读失败按未取消处理——取消只影响
// 是否允许认领等待审批的任务，误判成取消会让挂起任务被提前收场）。
func cancelledSession(ctx context.Context, ctl agentloop.Control, id taskboard.TaskID) bool {
	if ctl == nil {
		return false
	}
	signals, err := ctl.Poll(ctx, string(id))
	if err != nil {
		return false
	}
	for _, sig := range signals {
		if sig.Type == agentloop.SignalCancel {
			return true
		}
	}
	return false
}

// pausedSession 会话是否处于控制面暂停（读控制面真相；读失败按暂停处理，
// 宁可少领一拍也不在暂停期间再执行一轮）。
func pausedSession(ctx context.Context, ctl agentloop.Control, id taskboard.TaskID) bool {
	if ctl == nil {
		return false
	}
	signals, err := ctl.Poll(ctx, string(id))
	if err != nil {
		return true
	}
	for _, sig := range signals {
		if sig.Type == agentloop.SignalPause {
			return true
		}
	}
	return false
}

// publishSuspended 挂起收场：写结果事件 + 归还任务（**不完成**），同一事务。
//
// 为什么不能沿用 Finish：Finish = 写事件 + Complete（任务标 done）。挂起不是
// 完成——标 done 后任务不可再领，审批恢复入口就断了（issue #81/#84 的实锤
// 断点）。归还后任务回 open；claimReadyTask 按快照状态跳过它，直到决策落库。
//
// 用脱离取消的 ctx：挂起本身就是要释放执行资源，停机窗口里更要落库。
func publishSuspended(ctx context.Context, env *execEnv, task taskboard.Task, token string, res *agentloop.Result) {
	payload, err := encodeResult(res)
	if err != nil {
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, token)
		return
	}
	wctx := async.DetachedContext(ctx)
	err = env.store.Apply(wctx, func(ctx context.Context) error {
		if _, ierr := env.store.Events().Insert(ctx, eventbus.Event{
			SessionID:  string(task.ID),
			Type:       ResultEventType,
			Level:      "info",
			Payload:    payload,
			OccurredAt: time.Now(),
		}); ierr != nil {
			return errors.Wrap(ierr, "cluster: 写挂起事件失败", "task", string(task.ID))
		}
		return env.board.Release(ctx, task.ID, token)
	})
	if err != nil {
		// 整批回滚：任务仍被认领，租约到期后可被接管；claimReadyTask 会按
		// 快照状态跳过 waiting，不会空转。
		return
	}
}

// reserveQuota 在任务执行前预占配额（runtime#179 两级判据）：先全局池后
// 租户池，任一不足整单归还且拒绝原因可判（QuotaRejectReason）；拒绝不是
// 错误——错误只留给基础设施故障。
func (env *execEnv) reserveQuota(ctx context.Context, task taskboard.Task) (func(), QuotaRejectReason, error) {
	return env.reserveQuotaTwoLevel(ctx, task)
}

const maxLeaseCleanupTimeout = 5 * time.Second

// cleanupContext 构造收场阶段的有界上下文：脱离父 ctx 的取消信号（停机/租约
// 失格后仍须完成收场），保留 values 与观测富化、并绑定明确截止上界——
// 判据单源 async.DetachedWithTimeout（oekit/concurrency#459，收场两步拼装
// 的单源化；TTL 钳制策略由本调用方定：以 min(ttl, maxLeaseCleanupTimeout) 为界）。
func cleanupContext(ctx context.Context, ttl time.Duration) (context.Context, context.CancelFunc) {
	timeout := maxLeaseCleanupTimeout
	if ttl > 0 && ttl < timeout {
		timeout = ttl
	}
	return async.DetachedWithTimeout(ctx, timeout)
}

func closeLease(ctx context.Context, lease kw.LeaseSession, ttl time.Duration) {
	cctx, cancel := cleanupContext(ctx, ttl)
	defer cancel()
	_ = lease.Close(cctx)
}

func releaseTask(ctx context.Context, board taskboard.RenewingBoard, ttl time.Duration, id taskboard.TaskID, token string) {
	cctx, cancel := cleanupContext(ctx, ttl)
	defer cancel()
	_ = board.Release(cctx, id, token)
}

// runClaimedTask 执行一次已认领的任务，并回传结果（进程内 worker 与远程
// 执行机共用：租约会话、身份注入、收场同事务——纪律只此一份）。
func runClaimedTask(ctx context.Context, env *execEnv, loop *agentloop.Loop, task taskboard.Task) {
	lease, err := kw.NewLeaseSession(ctx, env.board, task, kw.LeaseSessionConfig{
		TTL:           env.leaseTTL,
		RenewInterval: env.leaseTTL / 3,
		RenewTimeout:  env.leaseRenewTimeout,
	})
	if err != nil {
		// 租约会话开不起来（凭据缺失等）⇒ 归还任务，让别的副本接手。
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, task.Lease.Token)
		return
	}
	defer closeLease(ctx, lease, env.leaseTTL)

	// 配额预占：先占额度再执行；余额不足就归还任务、不跑（不超卖）。
	// 预占与 Release 都凭存储铸造的 Token；正常收场显式归还，崩溃/失联由
	// TTL + 宿主 SweepExpired 回收。
	releaseQuota, reject, qerr := env.reserveQuota(ctx, task)
	if qerr != nil {
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, lease.Token())
		return
	}
	if reject != "" {
		// 配额拒绝：任务归还（不超卖），拒绝原因进观测面（全局 vs 租户
		// 是两个不同的处置方向：扩容 vs 调限额）。
		if env.onQuotaRejected != nil {
			env.onQuotaRejected(task, string(task.Tenant), reject)
		}
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, lease.Token())
		return
	}
	if releaseQuota != nil {
		defer releaseQuota()
	}
	env.recordTenantServed(string(task.Tenant))

	// 会话 ID = 任务 ID；本次用户输入 = 任务标题（Task.Title）。
	// 身份注入（#63）：GateIdentity 把 Task.Tenant 恢复进 ctx——闸与工具
	// 读到的请求身份面与单机形态同源（宿主实现，runtime 只搬运字节）。
	rctx := lease.Context()
	if env.gateIdentity != nil {
		rctx = env.gateIdentity(rctx, task)
	}
	// 分派判据：**本轮用户输入是否已 commit 进历史**（issue #233）。
	//
	// 旧判据只认「暂停收敛快照」（IsPausedSnapshot）⇒ 任何**中途已提交**的
	// 快照都走 Run，把 Task.Title 再追加一遍 ⇒ 崩溃接管 / 失败重试时用户
	// 输入被重复追加进会话历史（模型看到同一句话说了两遍），且每次失败
	// 重试再叠一条。
	//
	// paused 形态是本判据的**特例**（暂停标记 ⇒ 输入已在历史里），但它不
	// 该是唯一入口；显式保留它是为了不动既有暂停语义。
	//
	// 「快照不存在」= 崩溃在首次 commit 之前 ⇒ 输入还没进历史 ⇒ 走 Run。
	resume := false
	if snap, serr := env.store.Snapshots().Load(rctx, string(task.ID)); serr == nil {
		resume = agentloop.IsPausedSnapshot(&snap) ||
			agentloop.InputCommitted(&snap, task.Title)
	} else if !errors.Is(serr, checkpoint.ErrNotFound) {
		// 读不到快照就无法判定该 Run 还是 Resume；先归还任务，别猜着重跑。
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, lease.Token())
		return
	}
	var res *agentloop.Result
	var runErr error
	if resume {
		res, runErr = loop.Resume(rctx, string(task.ID))
	} else {
		res, runErr = loop.Run(rctx, string(task.ID), task.Title)
	}
	if runErr != nil {
		// 执行失败或租约失格（lease.Context 被取消）：归还任务。
		// 归还用认领时的令牌——租约已易主时它会被判 ErrLeaseLost，忽略即可
		// （新持有者已经接手，迟到者放不掉别人的闸正是判据要的）。
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, lease.Token())
		return
	}

	// 挂起 ≠ 完成：写 waiting 结果事件并归还任务，**不 Complete**。
	// 审批恢复入口见 Cluster.Approve（认领 → Loop.Approve → 收场同事务）。
	if res.Status == contract.StatusWaitingApproval || res.Paused {
		publishSuspended(ctx, env, task, lease.Token(), res)
		return
	}

	// 结果回传 + 任务收场：**同一事务**（pgstore.Finish）。
	//
	// 为什么必须同事务（分开写会留半截状态）：
	//
	//   - 事件写失败、任务仍被完成 ⇒ 任务已是终态，等待方永远等不到结果；
	//   - 事件写成功、任务完成失败（租约已被接管）⇒ 旧执行者的结果对外可见，
	//     等待方可能拿到过期执行者的结论。
	//
	// ⇒ 任一失败整批回滚：任务保持可恢复状态（租约到期后由别的副本接管
	// 重跑；幂等闸保证已施加的副作用不会被第二次施加）。
	payload, err := encodeResult(res)
	if err != nil {
		// 结果编码失败（不该发生）：归还任务，让别的副本接手。
		releaseTask(ctx, env.board, env.leaseTTL, task.ID, lease.Token())
		return
	}
	if err := finishResult(ctx, env, pgstore.FinishRequest{
		TaskID: task.ID,
		Token:  lease.Token(),
		Event: eventbus.Event{
			SessionID:  string(task.ID),
			Type:       ResultEventType,
			Level:      "info",
			Payload:    payload,
			OccurredAt: time.Now(),
		},
	}, string(task.ID)); err != nil {
		// 收尾失败（整批已回滚）：任务保持可恢复状态，等接管重跑——判据本身
		// 对（幂等闸兜重复施加），但**没有任何观测面**能看到它持续失败
		//（不产生事件）⇒ 同一任务跨副本无限重试时从外部不可诊断。按节流口径
		// 上报（issue #127）；任务状态与重试纪律不动。
		return
	}
}

// finishResult 结果收场（写结果事件 + 完成任务，同一事务）。
//
// 为什么单独成函数：收场失败是 worker 路径最需要观测的失败（issue #127），
// 单独成函数才能在仓内用 fake 注入「持续失败」，证明回调被调、错误不被吞。
//
// 失败口径：上抛（调用方据此保持任务可恢复、等接管重跑）+ 按节流口径上报。
func finishResult(ctx context.Context, env *execEnv, req pgstore.FinishRequest, sessionID string) error {
	err := env.finisher.Finish(ctx, req)
	if err != nil {
		env.reportWorkerError(err, phaseWorkerFinish, sessionID)
		return err
	}
	// 收场成功 = 这一会话的连续失败已恢复 ⇒ 清零计数。
	env.resetWorkerError(phaseWorkerFinish, sessionID)
	return nil
}

// forwardEvents 把 PG 事件面的新事件搬到本地 bus（全集群事件单点入本地）。
func (c *Cluster) forwardEvents(ctx context.Context) {
	cursor := uint64(0)
	for {
		if ctx.Err() != nil {
			return
		}
		evs, err := c.events.ListAfter(ctx, cursor, 200)
		if err == nil {
			for _, ev := range evs {
				if ev.ID > cursor {
					cursor = ev.ID
				}
				c.bus.Broadcast(ev)
			}
		}
		if retry.Wait(ctx, c.cfg.PollInterval) != nil {
			return
		}
	}
}

// randomID 随机标识（worker ID 后缀；委托 oekit/pkg/stringx.RandomTokenOrFallback）。
func randomID() string {
	tok, _ := stringx.RandomTokenOrFallback(6, stringx.TokenHex, func() string { return "fallback" })
	return tok
}
