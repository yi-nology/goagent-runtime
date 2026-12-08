// machine.go —— 远程执行机接待缝（issue #67）：注册/心跳/负载自报 +
// 拉取式派发。
//
// # 它补的是哪一段
//
// Cluster 的 worker 池是**副本进程内**的执行能力：任务认领经共享 PG 轮询，
// 但执行机本身没有登记与存活面。控制面与执行机**跨网段**（执行机不可被
// 控制面寻址、只能出站建连/主动拉取）时，唯一通用形态是执行机主动拉取。
// RemoteExecutor 就是这样一台执行机的进程内接待面：
//
//	启动：注册（登记 + 自报上限/标签）→ 起执行槽 + 心跳
//	每拍：凭身份向 DB 认领任务 → 租约会话 → 跑回合 → 收场同事务
//	收尾：排空在途 → 注销（没来得及注销就崩了 ⇒ TTL 到点判离线）
//
// # 与进程内 worker 的关系（零破坏并存）
//
// 认领/续期/归还/收场走 taskboard Board 四原语与**同一段**执行纪律
// （claimReadyTask / runClaimedTask 只此一份）——执行机不是第二种执行
// 语义，是同一语义的**另一台机器**。控制面照旧 Submit/Wait/WaitSince；
// 任务被谁领走（副本 worker 还是远程执行机）由认领的原子性裁决，等待方
// 无感。既有进程内 worker 的行为一字不改。
//
// # 租约纪律（pglease 的 DB 时钟同源）
//
// 心跳租约的到期时刻与在线判定都由**数据库时钟**铸造/裁决（MachineStore，
// 与 pgstore 各租约面同口径）：跨网段的存活事实是跨节点共享的事实，时间
// 源不能是任何一方的本地时钟。心跳失败不中断执行：TTL 到点判离线，正是
// 让身份事实回归 DB 时钟裁决——不静默、也不伪造。
//
// # 边界（issue #67 第 3 条）
//
// 机器归属/分组/配额等业务语义不进框架：Labels 是中性标签位（开放键，
// 框架只搬运不解释），宿主凭它自行表达与消费。
//
// # 网络面扩展位（本期不做）
//
// 控制面↔执行机的长连接、增量推送是可选增量：拉取式已是完整可用形态，
// 扩展位在心跳/认领节拍上——长连接通道可在不改认领判据（Board 四原语 +
// 租约）的前提下叠加，登记面不动。
package cluster

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/loop"
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/runner"
	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 远程执行机的缺省口径（显式可配，零值走默认——不猜）。
const (
	// DefaultMaxConcurrent 执行槽缺省数（= 并发上限自报的缺省值）。
	// 取 1：容量是**自报**面，宿主没声明就按最小能力跑并如实上报 1——
	// 上报值与执行侧实际上限同源（如实声明纪律），不替宿主猜一个大数。
	DefaultMaxConcurrent = 1
	// DefaultHeartbeatTTL 心跳租约缺省有效期。与 DefaultHeartbeatInterval
	// 的比例约 3:1：一次丢拍不误判离线，崩了的执行机至多 30s 后被判离线。
	DefaultHeartbeatTTL = 30 * time.Second
	// DefaultHeartbeatInterval 心跳缺省间隔。
	DefaultHeartbeatInterval = 10 * time.Second
)

// RemoteConfig 远程执行机装配配置。
//
// 生命周期: Experimental（v0.11.0 起，issue #67）——随接待缝演进，不承诺兼容。
type RemoteConfig struct {
	// ID 执行机身份（必填）。注册、心跳、任务认领（taskboard.AgentID）用
	// 同一身份：运维面凭任务行的 owner 字段直接对应到机器。
	ID string
	// Labels 中性标签位（开放键：框架只搬运不解释语义）。机器归属/分组/
	// 配额等业务语义不进框架——宿主凭这对键值自行表达与消费。
	Labels map[string]string
	// MaxConcurrent 并发上限自报（如实声明纪律：执行槽就按这个数装配，
	// 心跳里上报的也是它——上报值与执行侧实际上限同源）。零值 =
	// DefaultMaxConcurrent。
	MaxConcurrent int
	// Model 供应商中立的模型调用面（必填）。
	Model chat.Model
	// Tools 工具列表（名称/描述/参数模式/执行体）。
	Tools []pipeline.Tool
	// System 可选系统提示。
	System string
	// Budget 回合/工具额度；零值 = 不限。
	Budget roundguard.Budget
	// ApprovalGate 工具执行前的人工审批闸（宿主注入面）。
	//
	// ⚠ 与 Cluster.Config.ApprovalGate 同一口径：注册的工具里有声明
	// NeedsApproval 的而这里没装闸 ⇒ 启动直接失败（fail-closed）。
	ApprovalGate agentloop.ApprovalGateFunc
	// GateIdentity 执行前把 Task 里的宿主身份注入 ctx（与 Cluster.Config
	// 同名同义：闸与工具读到的请求身份面同源，#63）。
	GateIdentity func(ctx context.Context, t taskboard.Task) context.Context
	// DeltaSink 流式增量的宿主通道（与 Cluster.Config 同名同义，#61）。
	// 回调发生在**执行机**上；跨网段传输归宿主（本期无长连接面）。
	DeltaSink func(ctx context.Context, sessionID string, payload map[string]any)
	// LeaseTTL 任务认领租约有效期；零值 = DefaultLeaseTTL（与 Cluster
	// 同一口径）。
	LeaseTTL time.Duration
	// LeaseRenewTimeout 单拍续期超时（与 Cluster.Config 同名同义：零值走
	// kernel 缺省 LeaseTTL/4；负值装配期 fail-fast 拒绝）。
	LeaseRenewTimeout time.Duration
	// PollInterval 认领轮询间隔（执行槽空闲时的等待步长）；零值 =
	// DefaultPollInterval。
	PollInterval time.Duration
	// SideEffectTTL 工具副作用闸的租约有效期；零值 = DefaultSideEffectTTL
	// （与 Cluster 同一口径：接管重跑时已施加的副作用不会被第二次施加）。
	SideEffectTTL time.Duration
	// HeartbeatTTL 心跳租约有效期；零值 = DefaultHeartbeatTTL。过期未续
	// ⇒ 判离线（DB 时钟裁决，见包内「租约纪律」段）。
	HeartbeatTTL time.Duration
	// HeartbeatInterval 心跳间隔；零值 = DefaultHeartbeatInterval。
	// 建议 TTL ≈ 数倍间隔（缺省 3 倍）：一次丢拍不误判离线。
	HeartbeatInterval time.Duration
	// Control 会话控制面（可选；与 Cluster.Config.Control 同名同义）。
	// 控制存储必须跨执行机共享，否则暂停/取消只在本机可见。
	Control agentloop.Control
	// OutputValidator 终答契约校验（可选；与 Cluster.Config 同名同义）。
	OutputValidator func(ctx context.Context, content string) error
	// Executor 执行体身份（可选；空 = 每槽自动派生 ID/sN）。
	Executor string
	// Machine 执行机身份（可选；空 = ID）。Trace 的 machine 键。
	Machine string
	// SelectionReason 执行体选择原因（可选）。
	SelectionReason string
	// Descriptor 类型化能力声明（K-05 runner.Descriptor；nil = 不参与匹配）。
	// ID 为空时补成执行机身份；非空且与 ID 不一致即装配期拒绝。
	Descriptor *runner.Descriptor
	// Requirements 从 Task 元数据解出本次执行的能力要求（可选；nil = 无要求）。
	//
	// 拉取式匹配的输入：任务元数据怎么编码（Tenant/标签/宿主表）归宿主；
	// 本包只把它交给 runner.Match 判本机是否接单。返回 error 按不匹配处理
	// （fail-closed，任务留给别的执行机）。
	Requirements func(ctx context.Context, t taskboard.Task) (*runner.Requirements, error)
	// ReconcileTakeover 失联接管前的宿主对账闸（可选；与 Cluster.Config
	// 同名同义）。
	ReconcileTakeover func(ctx context.Context, t taskboard.Task) (bool, error)
	// Quota 跨执行机共享的配额原语（可选；与 Cluster.Config 同名同义）。
	Quota scheduling.QuotaStore
	// QuotaResource 配额资源键（Quota 非 nil 时必填）。
	QuotaResource string
	// QuotaAmount 每任务预占数量；<=0 = 1。
	QuotaAmount int64
	// QuotaTTL 预占有效期；<=0 = DefaultQuotaTTL。
	QuotaTTL time.Duration
	// QuotaSweepInterval 配额回收扫描周期；<=0 = DefaultQuotaSweepInterval。
	QuotaSweepInterval time.Duration
	// OnQuotaError 配额回收扫描失败回调（可选）。
	OnQuotaError func(error)
	// OnWorkerError worker 路径失败观测回调（可选；与 Cluster.Config 同名同义）。
	OnWorkerError func(err error, phase string)
	// Schema PG schema 名；零值 = DefaultSchema。
	Schema string
}

// remoteWithDefaults 零值走默认（与 Cluster.withDefaults 同款纪律）。
func remoteWithDefaults(cfg RemoteConfig) RemoteConfig {
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = DefaultMaxConcurrent
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = DefaultLeaseTTL
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.SideEffectTTL <= 0 {
		cfg.SideEffectTTL = DefaultSideEffectTTL
	}
	if cfg.HeartbeatTTL <= 0 {
		cfg.HeartbeatTTL = DefaultHeartbeatTTL
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if cfg.Schema == "" {
		cfg.Schema = DefaultSchema
	}
	if cfg.QuotaAmount <= 0 {
		cfg.QuotaAmount = 1
	}
	if cfg.QuotaTTL <= 0 {
		cfg.QuotaTTL = DefaultQuotaTTL
	}
	if cfg.QuotaSweepInterval <= 0 {
		cfg.QuotaSweepInterval = DefaultQuotaSweepInterval
	}
	return cfg
}

// RemoteExecutor 一台远程执行机的运行时：出站连 PG（不监听任何端口），
// 注册 → 心跳 → 拉取认领 → 执行 → 结果回传（PG 事件面）。
//
// 与 Cluster 并存零破坏：两者可以指向同一个 PG/schema——任务被谁领走由
// 认领原子性裁决。生命周期: Experimental（v0.11.0 起，issue #67）。
type RemoteExecutor struct {
	cfg      RemoteConfig
	pool     *pgxpool.Pool
	store    *pgstore.Store
	board    *pgstore.BoardStore
	machines *pgstore.MachineStore
	// env 执行路径的共享依赖面（与 Cluster 同一份，见 execEnv）。
	env   *execEnv
	agent taskboard.AgentID

	cancel context.CancelFunc
	// slotWg 只计执行槽 goroutine——CloseGraceful 的排空闸（心跳不参与
	// 排空：它随 ctx 退出）。
	slotWg sync.WaitGroup
	// wg 全部后台 goroutine（执行槽 + 心跳）——Close 的收尾闸。
	wg sync.WaitGroup
	// drainCh 排空信号：CloseGraceful 关闭它 ⇒ 执行槽不再认领新任务，
	// 在途执行自然收场。Start 里创建，只关一次（closed CAS 保证）。
	drainCh chan struct{}
	// started 已启动标志（重复启动拒绝；Start 与 Close 的先后判据）。
	started atomic.Bool
	// closed 已收尾标志（Close / CloseGraceful 幂等与事后拒绝的判据）。
	closed atomic.Bool
	// inflight 在途执行数——心跳里上报的负载就是它：负载是**数出来的**，
	// 不是猜的（如实声明纪律）。
	inflight atomic.Int64
}

// NewRemoteExecutor 装配一台远程执行机：校验配置 → 连 PG → 建表（幂等）→
// 打开各存储面。注册发生在 Start（装配不落库）。
func NewRemoteExecutor(ctx context.Context, cfg RemoteConfig, dsn string) (*RemoteExecutor, error) {
	if cfg.ID == "" {
		return nil, errors.New("cluster: 执行机缺身份（空 ID = 注册/心跳/认领无处安放）")
	}
	if cfg.Model == nil {
		return nil, errors.New("cluster: 执行机缺模型面（nil Model = 没有回合的另一端）")
	}
	if dsn == "" {
		return nil, errors.New("cluster: 执行机必须给 PG 连接串（出站拉取的唯一通道）")
	}
	if cfg.LeaseRenewTimeout < 0 {
		return nil, errors.New("cluster: LeaseRenewTimeout 不能为负")
	}
	cfg = remoteWithDefaults(cfg)
	if cfg.Quota != nil && cfg.QuotaResource == "" {
		return nil, errors.New("cluster: 配置了配额但没给 QuotaResource（空资源键无法记账）")
	}
	if cfg.Descriptor != nil {
		d := *cfg.Descriptor
		if d.ID == "" {
			d.ID = cfg.ID
		}
		if d.ID != cfg.ID {
			return nil, errors.Newf("cluster: 执行机 %s 的能力声明 ID 是 %q（必须与执行机身份一致）", cfg.ID, d.ID)
		}
		if err := d.Validate(); err != nil {
			return nil, errors.Wrap(err, "cluster: 执行机能力声明不合法", "machine", cfg.ID)
		}
		cfg.Descriptor = &d
	}

	// 与 Cluster.New 同款：连接池级指定 search_path——建表与读写必须在
	// 同一个 schema。
	pcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 解析 PG 连接串失败")
	}
	if pcfg.ConnConfig.RuntimeParams == nil {
		pcfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	pcfg.ConnConfig.RuntimeParams["search_path"] = cfg.Schema
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 执行机连 PG 失败")
	}
	if err := pgstore.EnsureSchema(ctx, pool, cfg.Schema); err != nil {
		pool.Close()
		return nil, errors.Wrap(err, "cluster: 执行机建参考表失败", "schema", cfg.Schema)
	}
	store := pgstore.NewStore(pool)
	board := store.Board()
	e := &RemoteExecutor{
		cfg:      cfg,
		pool:     pool,
		store:    store,
		board:    board,
		machines: store.Machines(),
		env: &execEnv{
			store:             store,
			board:             board,
			leaseTTL:          cfg.LeaseTTL,
			leaseRenewTimeout: cfg.LeaseRenewTimeout,
			gateIdentity:      cfg.GateIdentity,
			control:           cfg.Control,
			takeoverGate:      takeoverGate(cfg.ReconcileTakeover),
			quota:             cfg.Quota,
			quotaResource:     cfg.QuotaResource,
			quotaAmount:       cfg.QuotaAmount,
			quotaTTL:          cfg.QuotaTTL,
			quotaOwner:        cfg.ID,
			finisher:          store,
			workerErrors:      newWorkerErrorSink(cfg.OnWorkerError, workerErrorBackoff),
		},
		agent:   taskboard.AgentID(cfg.ID),
		drainCh: make(chan struct{}),
	}
	e.env.matchTask = e.matchTask
	return e, nil
}

// matchTask 判本机是否接这个任务（拉取式匹配）。
//
// 任务要求的来源是宿主回调 Requirements；本机能力声明与实时槽位交给
// kernel runner.Match。读要求失败/匹配失败都按「不接」处理（fail-closed，
// 任务留给别的执行机）。
func (e *RemoteExecutor) matchTask(ctx context.Context, t taskboard.Task) bool {
	if e.cfg.Descriptor == nil || e.cfg.Requirements == nil {
		return true
	}
	req, err := e.cfg.Requirements(ctx, t)
	if err != nil {
		return false
	}
	if req == nil {
		return true
	}
	slots := e.cfg.MaxConcurrent - int(e.inflight.Load())
	if slots < 0 {
		slots = 0
	}
	available := runner.Resources{
		CPU:         e.cfg.Descriptor.Capacity.CPU,
		MemoryBytes: e.cfg.Descriptor.Capacity.MemoryBytes,
		Slots:       slots,
	}
	verdict, err := runner.Match(*e.cfg.Descriptor, *req, available)
	if err != nil {
		return false
	}
	return verdict.OK
}

// Start 注册机器面并起执行槽与心跳。
//
// 注册失败 ⇒ 不起执行槽（接待缝先落库再生效：没登记上的执行能力不应该
// 偷偷干活）。执行槽数 = 自报并发上限（MaxConcurrent）——上报值与执行侧
// 实际上限同源（如实声明纪律）。
func (e *RemoteExecutor) Start(ctx context.Context) error {
	if e.closed.Load() {
		return errors.New("cluster: 已收尾的执行机不能启动")
	}
	if !e.started.CompareAndSwap(false, true) {
		return errors.New("cluster: 执行机已在运行（重复启动会起两套执行槽抢同一批任务）")
	}
	// 注册机器面：登记 + 自报上限/标签（TTL 判离线的起点）。
	if err := e.machines.Register(ctx, e.cfg.ID, pgstore.MachineInfo{
		Labels:        e.cfg.Labels,
		MaxConcurrent: e.cfg.MaxConcurrent,
	}, e.cfg.HeartbeatTTL); err != nil {
		e.started.Store(false) // 启动失败 = 未在运行：允许重试 Start
		return errors.Wrap(err, "cluster: 执行机注册失败", "machine", e.cfg.ID)
	}

	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel

	// 心跳：续期 + 负载自报。心跳失败不中断执行：TTL 到点判离线正是纪律
	// 本身——身份事实回归 DB 时钟裁决，不静默、也不伪造。
	//
	// 走 async.GoSafe（issue #123）：心跳里有真实 DB 调用（租约续期 + 负载
	// 自报），裸 goroutine 下一次 panic 就杀进程——与「心跳失败不中断执行」
	// 的语义直接矛盾。GoSafe 把 panic 收编上报（观测面留痕），心跳随之退出
	// ⇒ 不再续期 ⇒ TTL 到点判离线：仍是「身份事实回归 DB 时钟裁决」，不伪造。
	e.wg.Add(1)
	async.GoSafeLabeled("cluster.remote_heartbeat", func() {
		defer e.wg.Done()
		e.heartbeatLoop(runCtx)
	})

	// 工具管线：与 Cluster.Start 同一份装配（副作用闸在共享 PG 里 ⇒ 跨
	// 副本/跨机器的幂等语义同源）。
	pipe, err := pipeline.New(e.store.Effects(), e.cfg.SideEffectTTL, e.cfg.Tools)
	if err != nil {
		cancel()
		// 注册已落库而执行能力没起来 ⇒ 注销登记，不留「已注册但永不心跳」
		// 的幽灵行（TTL 虽然兜底，但当场注销让运维面立即诚实）。
		_ = e.deregister()
		e.started.Store(false) // 启动失败 = 未在运行：允许重试 Start
		return errors.Wrap(err, "cluster: 执行机装配工具管线失败")
	}
	spec := loopSpec{
		model:           e.cfg.Model,
		system:          e.cfg.System,
		budget:          e.cfg.Budget,
		approvalGate:    e.cfg.ApprovalGate,
		deltaSink:       e.cfg.DeltaSink,
		control:         e.cfg.Control,
		outputValidator: e.cfg.OutputValidator,
		executor:        e.cfg.Executor,
		machine:         e.cfg.Machine,
		selectionReason: e.cfg.SelectionReason,
	}
	if spec.machine == "" {
		spec.machine = e.cfg.ID
	}
	// 执行槽 = 自报并发上限：每槽一个 Loop（同一 Loop 的 Run 不得并发）。
	for i := 0; i < e.cfg.MaxConcurrent; i++ {
		slotSpec := spec
		if slotSpec.executor == "" {
			slotSpec.executor = e.cfg.ID + "/s" + strconv.Itoa(i)
		}
		loop, err := newExecLoop(e.store, pipe, slotSpec)
		if err != nil {
			cancel()
			_ = e.deregister()
			e.started.Store(false) // 启动失败 = 未在运行：允许重试 Start
			return errors.Wrap(err, "cluster: 执行机装配回合循环失败")
		}
		slot := &executor{id: slotSpec.executor, loop: loop}
		e.slotWg.Add(1)
		e.wg.Add(1)
		async.GoSafeLabeled("cluster.remote_slot", func() {
			defer e.wg.Done()
			defer e.slotWg.Done()
			e.pullLoop(runCtx, slot)
		})
	}
	// 配额回收节拍（判据在 QuotaStore；本函数只给周期）。
	if e.cfg.Quota != nil {
		e.wg.Add(1)
		async.GoSafeLabeled("cluster.remote_quota_sweeper", func() {
			defer e.wg.Done()
			RunQuotaSweeper(runCtx, e.cfg.Quota, e.cfg.QuotaSweepInterval, e.cfg.OnQuotaError)
		})
	}
	return nil
}

// pullLoop 一个执行槽的拉取循环：领任务 → 跑 → 回传结果 → 再领。
//
// 与进程内 runWorker 同一段判据（认领/排空竞争/租约会话/收场同事务都在
// 共享助手里），差异只有两处：身份是执行机身份；认领前后数负载。
func (e *RemoteExecutor) pullLoop(ctx context.Context, slot *executor) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-e.drainCh:
			return
		default:
		}
		task, ok := claimReadyTask(ctx, e.env, e.agent, e.env.leaseTTL)
		if !ok {
			if retry.Wait(ctx, e.cfg.PollInterval) != nil {
				return
			}
			continue
		}
		// 认领与排空竞争：排空已开始 ⇒ 归还刚领的这单（与 runWorker 同款：
		// 「停止接新任务」的窗口收到一次 List+Claim 往返内）。
		select {
		case <-e.drainCh:
			_ = e.board.Release(ctx, task.ID, task.Lease.Token)
			return
		default:
		}
		e.inflight.Add(1)
		// 在途计数的增减必须**对称**（issue #124）：任务执行链路上任何 panic
		// （宿主工具执行体、loop 内部）都会被外层 async.GoSafe 收编——进程
		// 不死，但裸的 Add(-1) 会被跳过 ⇒ inflight 从此永久虚高 1 ⇒ 心跳
		// 负载虚报 + matchTask 槽位判零 ⇒ 一次 panic = 执行机永久假满载，
		// 且外部没有任何信号（负载看起来只是「满」）。
		//
		// defer 让「-1」与「+1」同生共死：panic 也要还账。
		func() {
			defer e.inflight.Add(-1)
			runClaimedTask(ctx, e.env, slot.loop, task)
		}()
	}
}

// heartbeatLoop 心跳节拍：续期 + 负载自报。
//
// 委托 oekit/concurrency/loop 承接固定节拍（忙时丢 tick、单轮 panic 收编、
// 排空/取消时优雅排水）。单拍失败不重试不中断：下一拍会带上那时的新鲜负载；
// 持续失败 ⇒ TTL 到点判离线（诚实状态）。未注册身份的心跳会被显式拒绝
// （pgstore.ErrMachineNotFound）——同样走 TTL 判离线，不伪造在线。
func (e *RemoteExecutor) heartbeatLoop(ctx context.Context) {
	hbCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	async.GoSafeLabeled("cluster.remote_heartbeat_drain", func() {
		select {
		case <-e.drainCh:
			cancel()
		case <-hbCtx.Done():
		}
	})
	loop.Run(hbCtx, loop.Config{
		Interval:     e.cfg.HeartbeatInterval,
		FirstDelay:   e.cfg.HeartbeatInterval,
		IntervalMode: loop.IntervalFixed,
		Name:         "cluster-machine-heartbeat",
	}, func(runCtx context.Context) {
		_ = e.machines.Heartbeat(runCtx, e.cfg.ID, int(e.inflight.Load()), e.cfg.HeartbeatTTL)
	}).Wait()
}

// ID 执行机身份（= 任务认领的 taskboard.AgentID）。
func (e *RemoteExecutor) ID() string { return e.cfg.ID }

// InFlight 当前在途执行数（与心跳上报的负载同源——不是另一份真相）。
func (e *RemoteExecutor) InFlight() int { return int(e.inflight.Load()) }

// Board 任务认领面（宿主要自己播种/盘点任务时用；与 Cluster.Board 同款）。
func (e *RemoteExecutor) Board() *pgstore.BoardStore { return e.board }

// Machines 执行机登记面（宿主做运维视图时用：谁在线、各自上限与负载）。
func (e *RemoteExecutor) Machines() *pgstore.MachineStore { return e.machines }

// deregister 注销登记（收尾路径；池还没关，注销走得起）。
func (e *RemoteExecutor) deregister() error {
	return e.machines.Deregister(async.DetachedContext(context.Background()), e.cfg.ID)
}

// Close 立即收尾：**取消在途执行**（封口）→ 等 goroutine 退出 → 注销登记
// → 关连接池。
//
// 在途任务的处置与 Cluster.Close 同款：封口后归还失败 ⇒ 任务留在 claimed
// 状态，租约到期后由别的副本/机器接管重跑。注销失败显式返回（登记行要等
// TTL 到点才判离线——「没注销干净」必须让调用方知道，不静默降级成成功）。
// 幂等——重复 Close（含与 CloseGraceful 混用）返回 nil，只收尾一次。
func (e *RemoteExecutor) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	derr := e.deregister()
	if e.pool != nil {
		e.pool.Close()
	}
	return derr
}

// CloseGraceful 优雅收尾：**停止认领新任务，在途执行自然收场**（不封口），
// 全部执行槽退出后注销登记、关连接池。
//
//   - 排空完成 ⇒ 返回 nil（注销失败除外——同 Close 的口径显式返回）；
//   - ctx 到期仍未收场 ⇒ 回落 Close 的取消语义（在途封口、任务待接管），
//     并返回 ctx 的错误——「没排干净」必须让调用方知道，不静默降级成成功；
//   - 幂等：已收尾（含 Close 先手）再调返回 nil。
func (e *RemoteExecutor) CloseGraceful(ctx context.Context) error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	// 排空信号：执行槽不再领新活，在途的执行自然收场后退出循环。
	// 心跳槽也随它退（排空中的执行机马上要下线，续不续心跳无意义）。
	close(e.drainCh)
	drained := make(chan struct{})
	async.GoSafeLabeled("cluster.remote_graceful_drain", func() {
		e.slotWg.Wait()
		close(drained)
	})
	var drainErr error
	select {
	case <-drained:
	case <-ctx.Done():
		// 超时回落取消语义：在途封口（与 Close 同路径），任务留待接管。
		drainErr = errors.Wrap(ctx.Err(), "cluster: 执行机优雅收尾超时，已回落取消语义（在途封口，任务待接管）")
		if e.cancel != nil {
			e.cancel()
		}
		<-drained
	}
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	if derr := e.deregister(); derr != nil && drainErr == nil {
		drainErr = derr
	}
	if e.pool != nil {
		e.pool.Close()
	}
	return drainErr
}
