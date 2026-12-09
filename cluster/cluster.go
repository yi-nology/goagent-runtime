// Package cluster —— 多副本高可用装配模板（PostgreSQL + worker 池）。
//
// # 它是什么
//
// embedded（内存）与 standalone（SQLite 单文件）都是**单进程**形态：
// 进程退出历史即失、进程被换掉任务即悬空。本包给出第三种形态——
// **多个副本共享一个 PostgreSQL**：任一副本可接单，任一副本可执行，
// 同一份会话的执行权在集群内**有且只有一个副本**（认领 + 租约 + 接管代次，
// 全部走 kernel 的 taskboard 判据），副本崩了任务由别的副本接手，
// 已施加的工具副作用**不会被第二次执行**（幂等闸在共享的 PG 里）。
//
// # 分层（不发明第二套）
//
//	宿主产品      只写领域：系统提示、工具实现、模型供应商适配
//	cluster       本层：接单 → 派单 → 认领 → 执行 → 回传结果
//	kernel        判据：taskboard 抢占/租约/fence、sideeffect 幂等闸、
//	              roundguard 预算、eventbus 事件面
//	pgstore       参考实现：11 面存储门面（PG）
//
// 认领的原子性、租约的失格、接管的代次单调，全部是 kernel 的判据；本包
// 只做**接线**：把「投递 → 认领 → 执行 → 回传」串起来。
//
// # 任务模型
//
// 一个任务 = **一次待执行的会话**：
//
//   - 任务 ID = 会话 ID（taskboard.Task.ID）；
//   - taskboard.Task.Title 承载本次的用户输入（本模板的约定；kernel 的
//     Title 语义是「展示用标题」，这里借它当输入载体——taskboard 契约里
//     没有 payload 字段，本模板不为此新造一个存储面）；
//   - 会话历史由 checkpoint 累积（同 sessionID 的多次执行共享历史，
//     与 runtime.Run 的语义一致）。
//
// 投递（同 sessionID 再次投递 = 同一会话的下一轮）：
//
//   - 任务不存在   → 插入 open；
//   - 已终态       → 重新打开（清租约，**不重置 fence**：接管代次必须单调）；
//   - 正在进行中   → taskboard.ErrTaken（覆盖会让在途令牌失效且可能双执行）；
//   - 已排队       → 幂等无操作。
//
// # 结果回传
//
// 执行副本把结果作为**事件**写进 PG 事件面（eventbus.Store 面，kernel
// 判据：ID 单调、水位线无空洞），等待方按 sessionID 过滤取回。
// 走事件面而不是新增「结果表」：结果面不是判据面，事件面已经有跨副本
// 的次序与补灌语义，另造一张表等于让「同一事实有两份真相」。
//
// # 等待归属（issue #126）
//
// 等待起点（本次投递前的事件面水位线）按会话**排队**：同会话内第 N 次投递
// ↔ 第 N 次等待，一一配对。等待成功才消费起点（超时/取消不消费——重试仍从
// 同一起点等）。
//
// 为什么排队而不是单槽：等待起点是**每次投递**的属性，而 sessionID 是长期
// 会话身份（同一会话的第 2 轮与第 1 轮共用一个 ID）。单槽会被后一次投递
// 覆盖 ⇒ 先到的等待方从后一轮的起点开始扫，先撞上后一轮的结果——拿到的是
// 别人的结果（fail-open 但答非所问）。
//
// **边界：同一会话的并发投递不受支持**——宿主须按会话串行化投递与等待。
// 执行侧本就按「一会话一副本」判据（taskboard：进行中 ⇒ ErrTaken），本包
// 只关等待归属面：并发投递下「拿到哪一轮」由配对顺序决定，不承诺「一定是
// 自己那一轮」。跨副本等待另走 ResultCursor + WaitSince（自带起点，不吃
// 本地队列）。
//
// # 挂起审批 ≠ 完成（issue #81/#84）
//
// 执行返回 `waiting_approval` 时，任务**不得**标完成：完成态不可再领，
// 审批恢复入口就断了。本包的处置是「写 waiting 结果事件 + 归还任务」同一
// 事务（pgstore.Apply），**不 Complete**；认领面按 checkpoint 状态跳过
// waiting 会话（taskboard 状态词表没有 waiting 态，本包不新造）。
//
// 恢复入口 `Cluster.Approve(ctx, sessionID, callID, approved)`：认领任务
// （taskboard 原子判据）→ `agentloop.Loop.Approve`（与单机 Session.Approve
// 同一条判据，callID 精确匹配）→ 结果回传与任务收场同一事务；若审批后又
// 触发挂起，则再写 waiting 事件并归还任务。并发 Approve 只有一个赢家，
// 输家拿 ErrTaken/ErrTerminal，副作用不会重复施加。
//
// # 并发前提
//
// agentloop.Loop 的快照序号是**进程内单调游标**，同一 Loop 的 Run 不得并发
// 调用——本包的 worker 池**每个 worker 独占一个 Loop 实例**，互不共用；
// 同一会话也不会被两个 worker 同时执行（认领 + 租约保证）。
//
// # 远程执行机（跨网段接待缝，issue #67，Experimental v0.11.0 起）
//
// 上面各节描述的执行能力都在**副本进程内**（worker 池 = 副本 goroutine）。
// 执行机与控制面**跨网段**（执行机不可被控制面寻址、只能出站建连/主动拉取）
// 时，唯一通用形态是执行机主动拉取。RemoteExecutor 给出这条接待缝：
//
//   - 机器面：注册/心跳（TTL 判离线——到期时刻与在线判定都由**数据库时钟**
//     铸造，与 pgstore 各租约面同一纪律）+ 负载/并发上限自报（如实声明：
//     执行槽按声明的上限起，心跳里报的负载是数出来的在途数）；
//   - 拉取式派发：执行机凭身份（RemoteConfig.ID 即 taskboard.AgentID）向
//     DB 认领任务——认领/续期/归还/收场走 taskboard Board 四原语，与进程内
//     worker 跑**同一段**执行纪律（claimReadyTask / runClaimedTask 只此
//     一份），不另造第二套；
//   - 边界：机器归属/分组/配额等业务语义不进框架——Labels 是中性标签位
//     （开放键，框架只搬运不解释），宿主凭它自行表达与消费。
//
// 结果回传与进程内 worker 同一面（PG 事件面）：控制面照旧用 Cluster 的
// Wait / WaitSince 取回——执行在副本内还是跨网段执行机上，等待方无感。
//
// 网络面（控制面↔执行机的长连接、增量推送）是**可选增量，本期不做**：
// 拉取式已是完整可用形态；扩展位在心跳/认领节拍上——长连接通道可在不改
// 认领判据（Board 四原语 + 租约）的前提下叠加，登记面（pgref_machine）
// 不动。
//
// 生命周期: Experimental（v0.9.0 定级基线；ADR-004 波次接入 api-lifecycle 清单；
// 远程执行机接待缝 v0.11.0 起，issue #67）
package cluster

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/observe"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// ResultEventType 结果事件类型：执行副本把一次执行的 Result 写进事件面，
// 等待方按 (sessionID, 本类型) 取回。
const ResultEventType = "session.result"

// 默认参数（显式可配，零值走默认——不猜）。
const (
	// DefaultWorkers 默认 worker 数。
	DefaultWorkers = 4
	// DefaultLeaseTTL 默认认领租约有效期。取 30s：足够一次典型回合，
	// 又不至于让崩溃副本的任务被锁太久。
	DefaultLeaseTTL = 30 * time.Second
	// DefaultPollInterval 默认轮询间隔（worker 空闲时的等待步长）。
	DefaultPollInterval = 300 * time.Millisecond
	// DefaultWaitTimeout 默认等待结果的超时。
	DefaultWaitTimeout = 2 * time.Minute
	// DefaultSchema 默认 schema 名（PG 的 public）。
	DefaultSchema = "public"
	// maxPendingWaits 单会话「未消费等待起点」的上限（issue #126）。
	//
	// 等待起点按投递顺序排队（见 Cluster.baselines），而等待方可能迟迟不来
	// 等（只投递不等待）⇒ 队列会一直长。上限到了就**响亮拒绝**新的投递
	// （Submit 在投递之前拒，不留「没有等待起点的作业」），而不是静默丢弃
	// 起点（丢弃 ⇒ 那一轮的结果会被下一次 Wait 误取）。
	//
	// 64 轮远大于正常用法（宿主通常投递一轮等一轮），只兜住「用法错乱」。
	maxPendingWaits = 64
	// DefaultSideEffectTTL 工具副作用闸的租约有效期（与 runtime 模板同口径：
	// 30s）。它与**任务认领租约**是两回事：前者管「同一副作用至多施加一次」，
	// 后者管「同一任务同一时刻只有一个副本在跑」。
	//
	// 调小它 = 执行被取消后被扣住的闸更快回到可认领（接管延迟下限）；
	// 调大它 = 给长工具施加段更宽的持有窗。取消路径的闸回收缺陷（清理
	// ctx 已取消 ⇒ Abandon 静默失败 ⇒ 扣到 TTL）见 goagent-kernel 侧议题。
	DefaultSideEffectTTL = 30 * time.Second
	// DefaultQuotaTTL 配额预占的缺省有效期（崩溃兜底；正常路径显式 Release）。
	DefaultQuotaTTL = time.Hour
)

// Config 集群模板装配配置（宿主注入面 + 集群口径）。
type Config struct {
	// Model 供应商中立的模型调用面（必填）。
	Model chat.Model
	// Tools 工具列表（名称/描述/参数模式/执行体）。
	Tools []pipeline.Tool
	// System 可选系统提示。
	System string
	// Budget 回合/工具额度；零值 = 不限。
	Budget roundguard.Budget
	// Observer 事件观测回调；nil = 不出事件给宿主。
	Observer observe.Sink
	// ApprovalGate 工具执行前的人工审批闸（宿主注入面）。
	//
	// ⚠️ 只要注册的工具里有声明 pipeline.Tool.NeedsApproval 的，这里**必须**
	// 装配闸——否则集群启动直接失败（fail-closed）。装配层不提供「默认放行」
	// 这条路：审批被静默绕过是安全缺陷。
	ApprovalGate agentloop.ApprovalGateFunc
	// Workers worker 池大小；零值 = DefaultWorkers。
	Workers int
	// LeaseTTL 认领租约有效期；零值 = DefaultLeaseTTL。
	LeaseTTL time.Duration
	// LeaseRenewTimeout 单拍续期超时（透传给 kernel worker.LeaseSessionConfig.RenewTimeout，
	// 零值 = kernel 缺省 LeaseTTL/4；负值装配期 fail-fast 拒绝）。
	LeaseRenewTimeout time.Duration
	// PollInterval worker 空闲轮询间隔；零值 = DefaultPollInterval。
	PollInterval time.Duration
	// ReadyBatch 批量领取档位（runtime#173，可选；零值 = 关闭，认领路径
	// 逐字不变）。> 0 时 worker 认领改走 pgstore 的 ReadyBoard.ClaimReady
	//（就绪索引 + 单查询 + FOR UPDATE SKIP LOCKED）——空转副本不再全表扫，
	// 列表量不随任务总量线性放大。宿主过滤（挂起等审批/暂停/能力匹配）
	// 在批量认领**之后**执行，落选的认领当场归还。约束：与
	// ReconcileTakeover 互斥（对账闸要在认领**前**问宿主，批量认领做不到
	// 先问后领）——两者同时声明在装配期 fail-fast 拒绝。
	ReadyBatch int
	// WaitTimeout Wait 的默认超时；零值 = DefaultWaitTimeout。
	WaitTimeout time.Duration
	// SideEffectTTL 工具副作用闸的租约有效期；零值 = DefaultSideEffectTTL。
	// 与任务认领租约（LeaseTTL）是两回事，见 DefaultSideEffectTTL 注释。
	SideEffectTTL time.Duration
	// Schema PG schema 名；零值 = DefaultSchema。
	Schema string

	// DeltaSink 流式增量的宿主通道，透传给 worker loop（agentloop.Config.DeltaSink，
	// #61）。nil = 维持现状（Joint 形态且无 Bus ⇒ 增量丢弃，只有 Result.Final）。
	// 回调发生在**执行副本**上；跨副本传输由宿主实现（如 PG 流表），runtime 不绑定。
	DeltaSink func(ctx context.Context, sessionID string, payload map[string]any)

	// TaskIdentity 投递时把宿主身份编码进 Task.Tenant（open key，内核不解释语义）。
	// 与 GateIdentity 成对使用：单机/cluster 共用同一套 ApprovalGate（闸只读 ctx），
	// 宿主不必再自建「会话→身份」传输表（#63）。nil = 不携带。
	TaskIdentity func(ctx context.Context, sessionID, user string) string

	// GateIdentity 执行前把 Task 里的宿主身份注入 ctx（经 loop.Run 的 ctx 传递）。
	// 注入后的 ctx 同时是模型调用与工具执行的 ctx ⇒ 工具/闸都能读到身份面。
	// nil = 不注入（闸在 worker 侧读不到请求身份，宿主自行兜底）。
	GateIdentity func(ctx context.Context, t taskboard.Task) context.Context
	// Control 会话控制面（可选；nil = 不接控制面）。非 nil 时 worker 在安全点
	// 消费 Pause/Cancel/Steer/Queue，暂停会话不重复认领；控制存储必须跨副本
	// 共享（内存实现只适合单机/测试）。
	Control agentloop.Control
	// OutputValidator 终答契约校验（可选；nil = 不校验）。不合规结果不落
	// succeeded。
	OutputValidator func(ctx context.Context, content string) error
	// Executor 执行体身份（可选；空 = 每 worker 槽自动派生 agentID/wN，
	// Approve/Pending 用 agentID/approve）。Trace 的 executor 键。
	Executor string
	// Machine 执行机身份（可选；空 = 副本 agentID）。Trace 的 machine 键。
	Machine string
	// SelectionReason 执行体选择原因（可选；Trace 九问「为何选它」）。
	SelectionReason string
	// ReconcileTakeover 失联接管前的宿主对账闸（可选；nil = 不设闸）。
	//
	// 过期租约的任务在重新认领前先问宿主「旧执行体是否仍在跑/是否已施加
	// 副作用」；返回 false 或 error 都按「不接管」处理（fail-closed）。
	// 对账本体归 sideeffect/handoff/adjudicate，本包只提供接缝。
	ReconcileTakeover func(ctx context.Context, t taskboard.Task) (bool, error)
	// Quota 跨副本共享的配额原语（kernel scheduling.QuotaStore；可选）。
	//
	// 非 nil 时每个任务执行前 ReserveLease（Resource/Amount 本配置给出），
	// 收场时凭 Token Release；余额不足则归还任务、不执行（不超卖）。预占
	// 过期由宿主 Reconciler/SweepExpired 回收（TTL 兜底，正常路径显式释放）。
	Quota scheduling.QuotaStore
	// QuotaResource 配额资源键（Quota 非 nil 时必填）。
	QuotaResource string
	// QuotaAmount 每任务预占数量；<=0 = 1。
	QuotaAmount int64
	// QuotaTTL 预占有效期；<=0 = DefaultQuotaTTL。
	QuotaTTL time.Duration
	// QuotaSweepInterval 配额回收扫描周期；<=0 = DefaultQuotaSweepInterval。
	// 仅 Quota 非 nil 时启用。
	QuotaSweepInterval time.Duration
	// TenantQuotaLimit 租户维度并发上限（runtime#179，可选；nil = 不启用
	// 租户限流——既有单租户配额路径逐字不变）。键：租户标识（任务自带
	// Task.Tenant，开放键）；返回值：该租户在 QuotaResource 上的并发预占
	// 上限，<=0 = 该租户不受限。两级判据顺序确定：先全局池后租户池，
	// 任一不足整单归还任务且原因可判（OnQuotaRejected / 全局 vs 租户）。
	TenantQuotaLimit func(tenant string) int64
	// OnQuotaRejected 配额拒绝观测（可选；nil = 只归还任务不回调）。
	// reason 可判：QuotaRejectGlobal（该扩容）vs QuotaRejectTenant（调租户
	// 限额或等下一拍）。
	OnQuotaRejected func(task taskboard.Task, tenant string, reason QuotaRejectReason)
	// TenantFair 租户公平消费（runtime#179，可选；默认关）。开启时批量
	// 认领的候选按租户欠账排序消费（kernel FairPicker，权重同份）——低频
	// 租户不被饿死。欠账是副本本地计数；跨副本公平由宿主持久化 Served
	//（FairPicker.Served 快照语义）。无租户声明的任务不参与公平序。
	TenantFair bool
	// OnQuotaError 配额回收扫描失败回调（可选；nil = 只跳过本拍）。
	OnQuotaError func(error)
	// OnWorkerError worker 路径失败观测回调（可选；nil = 不回调）。
	//
	// 口径：worker 路径上**被吞掉**的失败在此上报——任务板 List 失败
	//（认领面读不到任务 ⇒ 本拍无活可干）、结果收场 Finish 失败（写事件 +
	// 完成任务整批回滚）。这两类失败**不产生事件**，而 Observer 只看事件面
	// ⇒ PG 抖动时集群集体空转、或某任务跨副本无限重试，从外部完全不可诊断
	//（issue #127）。
	//
	// 形态与 agentloop.Config.OnEmitError 同款（宿主自己落日志/打点，本包
	// 不替宿主决定观测形态）。phase 是稳定词表："list"（任务板读面）/
	// "finish"（结果收场）。
	//
	// 失败会被节流：同一会话同一阶段的连续失败只在首次与退避到期（30s）时
	// 回调，累计次数进错误文本——不刷屏，但「在持续失败」看得见。
	OnWorkerError func(err error, phase string)
}

// Cluster 多副本集群运行时。
type Cluster struct {
	cfg     Config
	pool    *pgxpool.Pool
	store   *pgstore.Store
	board   *pgstore.BoardStore
	events  *pgstore.EventStore
	bus     *eventbus.Bus
	agentID taskboard.AgentID
	// env 执行路径的共享依赖面（与 RemoteExecutor 同一份，见 execEnv）。
	env *execEnv

	workers []*executor
	stop    func()
	cancel  context.CancelFunc
	// wg 全部后台 goroutine（worker + 事件转发器 + 排空等待）——Close 的
	// 收尾闸。
	wg sync.WaitGroup
	// workerWg 只计 worker 执行 goroutine——CloseGraceful 的排空闸
	// （转发器不参与排空：它在收尾时随 ctx 退出）。
	workerWg sync.WaitGroup
	// drainCh 排空信号：CloseGraceful 关闭它 ⇒ worker 不再认领新任务，
	// 在途执行自然收场。New 里创建，只关一次（closed CAS 保证）。
	drainCh chan struct{}
	// closed 已收尾标志（Close / CloseGraceful 幂等与事后拒绝的判据）。
	closed atomic.Bool

	// mu 保护 baselines（等待起点队列）。
	mu sync.Mutex
	// baselines 会话 → **等待起点队列**（每次成功投递压一条，等待方按投递
	// 顺序取用）。
	//
	// 为什么需要它：结果事件按 sessionID 过滤，而 sessionID 是**长期会话
	// 身份**——同一会话的第 2 轮与第 1 轮共用一个 ID。等待方若从事件流开头
	// 扫，会先撞上第 1 轮的结果并立刻返回（拿到的不是本轮结果）。
	// 投递前记下的水位线把「上一轮的结果」挡在起点之外。
	//
	// 为什么是队列而不是单槽（issue #126）：等待起点是**每次投递**的属性。
	// 单槽会被后一次投递**覆盖**（后一轮的水位线盖掉前一轮的）⇒ 先到的
	// 等待方从后一轮的起点开始扫，先撞上后一轮的结果——拿到的是别人的结果
	//（fail-open 但答非所问）。
	//
	// 配对口径：同会话内第 N 次投递 ↔ 第 N 次等待，一一对应。等待**成功**
	// 才消费起点（超时/取消不消费——重试仍从同一起点等）。
	//
	// 边界（issue #126）：**同一会话的并发投递不受支持**——宿主须按会话串行化
	// 投递与等待。执行侧本就按「一会话一副本」判据（taskboard），本单只关
	// 等待归属面：并发投递时「拿到哪一轮」由配对顺序决定，不承诺「一定是自己
	// 那一轮」。
	baselines map[string][]uint64
}

// New 装配集群模板：连 PG → 建表（幂等）→ 打开各存储面。
//
// dsn 是 PostgreSQL 连接串；schema 里的参考表由本函数幂等建好
// （pgstore.EnsureSchema），**不必**由宿主预先执行迁移脚本。
func New(ctx context.Context, cfg Config, dsn string) (*Cluster, error) {
	if cfg.Model == nil {
		return nil, errors.New("cluster 缺模型面（nil Model = 没有回合的另一端）")
	}
	if dsn == "" {
		return nil, errors.New("cluster 必须给 PG 连接串（空 DSN = 无处安放会话与租约）")
	}
	if cfg.LeaseRenewTimeout < 0 {
		return nil, errors.New("cluster: LeaseRenewTimeout 不能为负")
	}
	cfg = withDefaults(cfg)
	if cfg.Quota != nil && cfg.QuotaResource == "" {
		return nil, errors.New("cluster: 配置了配额但没给 QuotaResource（空资源键无法记账）")
	}
	if cfg.ReadyBatch < 0 {
		return nil, errors.New("cluster: ReadyBatch 不能为负（零值 = 关闭批量领取）")
	}
	if cfg.ReadyBatch > 0 && cfg.ReconcileTakeover != nil {
		return nil, errors.New("cluster: ReadyBatch 与 ReconcileTakeover 互斥（对账闸要求认领前问宿主，批量认领做不到先问后领）")
	}

	// 连接池级指定 search_path：**建表与读写必须在同一个 schema**——
	// 只在建表时切 schema 而读写走连接缺省 schema，等于「表建了但读不到」。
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
		return nil, errors.Wrap(err, "cluster: 连接 PG 失败")
	}
	if err := pgstore.EnsureSchema(ctx, pool, cfg.Schema); err != nil {
		pool.Close()
		return nil, errors.Wrap(err, "cluster: 建参考表失败", "schema", cfg.Schema)
	}
	store := pgstore.NewStore(pool)
	board := store.Board()
	agentID := taskboard.AgentID("cluster-" + randomID())
	c := &Cluster{
		cfg:     cfg,
		pool:    pool,
		store:   store,
		board:   board,
		events:  store.Events(),
		bus:     eventbus.New(),
		agentID: agentID,
		env: newExecEnv(execEnvOpts{
			store:             store,
			board:             board,
			leaseTTL:          cfg.LeaseTTL,
			leaseRenewTimeout: cfg.LeaseRenewTimeout,
			gateIdentity:      cfg.GateIdentity,
			control:           cfg.Control,
			reconcileTakeover: cfg.ReconcileTakeover,
			quota:             cfg.Quota,
			quotaResource:     cfg.QuotaResource,
			quotaAmount:       cfg.QuotaAmount,
			quotaTTL:          cfg.QuotaTTL,
			quotaOwner:        string(agentID),
			tenantQuotaLimit:  cfg.TenantQuotaLimit,
			onQuotaRejected:   cfg.OnQuotaRejected,
			tenantFair:        cfg.TenantFair,
			onWorkerError:     cfg.OnWorkerError,
		}),
		baselines: map[string][]uint64{},
		drainCh:   make(chan struct{}),
	}
	return c, nil
}

// takeoverGate 把宿主钩子收成布尔闸：error 与 false 同义（不接管）。
func takeoverGate(fn func(context.Context, taskboard.Task) (bool, error)) func(context.Context, taskboard.Task) bool {
	if fn == nil {
		return nil
	}
	return func(ctx context.Context, t taskboard.Task) bool {
		ok, err := fn(ctx, t)
		return err == nil && ok
	}
}

// withDefaults 零值走默认（不猜宿主意图，但也绝不静默降级成别的口径）。
func withDefaults(cfg Config) Config {
	if cfg.Workers <= 0 {
		cfg.Workers = DefaultWorkers
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = DefaultLeaseTTL
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.WaitTimeout <= 0 {
		cfg.WaitTimeout = DefaultWaitTimeout
	}
	if cfg.SideEffectTTL <= 0 {
		cfg.SideEffectTTL = DefaultSideEffectTTL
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

// Board 暴露任务认领面（宿主要播种拓扑、或自己做运维视图时用）。
func (c *Cluster) Board() *pgstore.BoardStore { return c.board }

// Events 暴露事件面（宿主要跨副本订阅时用）。
func (c *Cluster) Events() *pgstore.EventStore { return c.events }

// Effects 暴露副作用闸面（宿主做对账裁决时用；也可用于演练崩溃现场）。
func (c *Cluster) Effects() *pgstore.EffectStore { return c.store.Effects() }

// Submit 投递一次待执行的会话（同 sessionID 再次投递 = 同一会话的下一轮）。
//
// 挂起等审批的会话**不走 Submit 恢复**：它已在队列里（open），Submit 是
// 幂等无操作；恢复入口是 Approve（见 approve.go）。
//
// 投递**前**记下事件面水位线（等待起点）：本轮的结果事件必然在它之后
// （事件 ID 单调无空洞）⇒ 等待方从这条线往后取，不会把上一轮的结果当成
// 本轮的返回。
//
// 等待起点按投递顺序**排队**（同会话第 N 次投递 ↔ 第 N 次等待，见
// Cluster.baselines）。边界：同一会话的并发投递不受支持，宿主须按会话
// 串行化投递与等待（issue #126）。
func (c *Cluster) Submit(ctx context.Context, sessionID, user string) error {
	if sessionID == "" {
		return errors.New("cluster: 会话 ID 不能为空")
	}
	// 等待起点队列的闸：未消费的起点过多 ⇒ 宿主没按会话串行化（投递了一堆
	// 却只等少数几轮）⇒ 响亮拒绝，不静默把队列撑爆。
	//
	// **在投递之前**拒：否则会留下一轮没有等待起点的作业，它的结果会被
	// 下一次 Wait 误取（又是一次「答非所问」）。
	if pending := c.pendingWaits(sessionID); pending >= maxPendingWaits {
		return errors.Newf(
			"cluster: 该会话的未消费等待起点过多（%d ≥ %d）——宿主须按会话串行化投递与等待",
			pending, maxPendingWaits)
	}
	base, err := c.events.MaxID(ctx)
	if err != nil {
		return errors.Wrap(err, "cluster: 读事件面水位线失败", "session", sessionID)
	}
	task := taskboard.Task{
		ID:    taskboard.TaskID(sessionID),
		Title: user,
		State: taskboard.StateOpen,
	}
	if c.cfg.TaskIdentity != nil {
		// 身份随任务走（Tenant 是 open key，内核不解释）——执行副本经
		// GateIdentity 恢复进 ctx，见 #63。
		task.Tenant = c.cfg.TaskIdentity(ctx, sessionID, user)
	}
	if err := c.board.Submit(ctx, task); err != nil {
		return err
	}
	c.pushBaseline(sessionID, base)
	return nil
}

// pushBaseline 登记一次投递的等待起点（入队尾）。
func (c *Cluster) pushBaseline(sessionID string, cursor uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.baselines[sessionID] = append(c.baselines[sessionID], cursor)
}

// peekBaseline 看该会话下一次待用的等待起点（不消费）；未登记过 = 0（从
// 事件流开头找）。
func (c *Cluster) peekBaseline(sessionID string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	queue := c.baselines[sessionID]
	if len(queue) == 0 {
		return 0, false
	}
	return queue[0], true
}

// dropBaseline 消费一次等待起点（等待成功后调用）：只丢队头那一条——
// 队头不是它说明已被别的等待方消费过，不重复丢。
func (c *Cluster) dropBaseline(sessionID string, base uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	queue := c.baselines[sessionID]
	if len(queue) == 0 || queue[0] != base {
		return
	}
	rest := queue[1:]
	if len(rest) == 0 {
		delete(c.baselines, sessionID)
		return
	}
	c.baselines[sessionID] = rest
}

// pendingWaits 该会话未消费的等待起点数。
func (c *Cluster) pendingWaits(sessionID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.baselines[sessionID])
}

// Run 投递并等待结果（同步语义：内部 = Submit + Wait）。
//
// 边界：同一会话的并发投递不受支持，宿主须按会话串行化（见 Submit / Wait
// 的边界声明，issue #126）。
func (c *Cluster) Run(ctx context.Context, sessionID, user string) (*agentloop.Result, error) {
	if err := c.Submit(ctx, sessionID, user); err != nil {
		return nil, err
	}
	return c.Wait(ctx, sessionID)
}

// Wait 等待某会话的执行结果（结果经事件面回传）。
//
// 起点 = 本会话**下一次未消费**的投递前水位线（见 Submit）：上一轮的结果在
// 起点之前，不会被当成这一轮的返回。
//
// 配对口径：同会话内第 N 次投递 ↔ 第 N 次等待（等待起点按投递顺序排队，
// 见 Cluster.baselines）。等待**成功**才消费起点；超时/取消不消费——重试
// 仍从同一起点等（起点是「本轮」的锚，丢了它重试就会拿到别的轮次）。
//
// 边界（issue #126）：**同一会话的并发投递不受支持**——宿主须按会话串行化
// 投递与等待。执行侧按「一会话一副本」判据（taskboard），本单只关等待归属
// 面：并发投递下「拿到哪一轮」由配对顺序决定，不承诺「一定是自己那一轮」。
//
// 超时口径：ctx 取消 ⇒ 返回 ctx.Err()；到达 WaitTimeout ⇒ ErrWaitTimeout。
func (c *Cluster) Wait(ctx context.Context, sessionID string) (*agentloop.Result, error) {
	base, registered := c.peekBaseline(sessionID)
	res, err := c.WaitSince(ctx, sessionID, base)
	if err != nil {
		return nil, err
	}
	if registered {
		c.dropBaseline(sessionID, base)
	}
	return res, nil
}

// ResultCursor 返回当前事件面水位线（等待起点）。
//
// 跨副本等待用：本副本投递、另一副本等待时，把这个游标交给 WaitSince
// （另一副本没有本会话的投递记录，取不到起点）。
func (c *Cluster) ResultCursor(ctx context.Context) (uint64, error) {
	return c.events.MaxID(ctx)
}

// WaitSince 从 since 之后的事件里等本会话的结果（跨副本等待用）。
// 轮询节拍与超时/取消交由 oekit/concurrency/retry.Poll 承接（零 timer 泄漏）。
func (c *Cluster) WaitSince(ctx context.Context, sessionID string, since uint64) (*agentloop.Result, error) {
	if sessionID == "" {
		return nil, errors.New("cluster: 等待结果的会话 ID 不能为空")
	}
	cursor := since
	var found *agentloop.Result
	err := retry.Poll(ctx, c.cfg.PollInterval, c.cfg.WaitTimeout, func() (bool, error) {
		evs, err := c.events.ListAfter(ctx, cursor, 200)
		if err != nil {
			return false, errors.Wrap(err, "cluster: 读事件面失败", "session", sessionID)
		}
		for _, ev := range evs {
			if ev.ID > cursor {
				cursor = ev.ID
			}
			if ev.SessionID != sessionID || ev.Type != ResultEventType {
				continue
			}
			res, err := decodeResult(ev.Payload)
			if err != nil {
				return false, errors.Wrap(err, "cluster: 结果事件解码失败", "session", sessionID)
			}
			found = res
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		if errors.Is(err, retry.ErrTimeout) {
			return nil, errors.Wrap(ErrWaitTimeout, "等待会话结果超时", "session", sessionID)
		}
		return nil, err
	}
	return found, nil
}

// ErrWaitTimeout 等待结果超时（结果仍未到达事件面）。
var ErrWaitTimeout = errors.New("cluster: 等待会话结果超时")

// resultPayload 结果事件的载荷（JSON 字符串形态——payload 是 map[string]any，
// 结构体经 JSON 往返会退化成 map[string]any，类型不稳；故载荷本身是
// 一个 JSON 字符串，取回时按固定结构解码，类型稳定）。
type resultPayload struct {
	// RunID 执行身份（Trace Session→Run 锚点的跨副本回传，issue #42）。
	RunID     string   `json:"run_id,omitempty"`
	Status    string   `json:"status"`
	Final     string   `json:"final"`
	Rounds    int      `json:"rounds"`
	ToolCalls int      `json:"tool_calls"`
	Uncertain []string `json:"uncertain,omitempty"`
	// PendingCallID 挂起等审批的调用 ID（Status=waiting_approval 时有值；
	// Cluster.Approve 的锚点）。挂起结果经事件面回传，等待方据此落决策。
	PendingCallID string `json:"pending_call_id,omitempty"`
	// Paused 控制面暂停收敛（Status=running；任务已归还，等 Resume）。
	Paused bool `json:"paused,omitempty"`
	// ControlCommandID 触发暂停/取消的指令 ID。
	ControlCommandID string `json:"control_command_id,omitempty"`
	// ControlAckFailed 控制面 Ack 失败次数（进度已提交、控制面未收口）。
	ControlAckFailed int `json:"control_ack_failed,omitempty"`
}

// encodeResult 结果 → 事件载荷。
func encodeResult(res *agentloop.Result) (map[string]any, error) {
	if res == nil {
		return nil, errors.New("cluster: 结果为空（无内容可回传）")
	}
	raw, err := json.Marshal(resultPayload{
		RunID:            res.RunID,
		Status:           res.Status,
		Final:            res.Final,
		Rounds:           res.Rounds,
		ToolCalls:        res.ToolCalls,
		Uncertain:        res.Uncertain,
		PendingCallID:    res.PendingCallID,
		Paused:           res.Paused,
		ControlCommandID: res.ControlCommandID,
		ControlAckFailed: res.ControlAckFailed,
	})
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 结果序列化失败")
	}
	return map[string]any{"result": string(raw)}, nil
}

// decodeResult 事件载荷 → 结果。
func decodeResult(payload map[string]any) (*agentloop.Result, error) {
	raw, ok := payload["result"].(string)
	if !ok || raw == "" {
		return nil, errors.New("cluster: 事件载荷缺 result 字段")
	}
	var p resultPayload
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil, errors.Wrap(err, "cluster: 结果载荷解析失败")
	}
	return &agentloop.Result{
		RunID:            p.RunID,
		Status:           p.Status,
		Final:            p.Final,
		Rounds:           p.Rounds,
		ToolCalls:        p.ToolCalls,
		Uncertain:        p.Uncertain,
		PendingCallID:    p.PendingCallID,
		Paused:           p.Paused,
		ControlCommandID: p.ControlCommandID,
		ControlAckFailed: p.ControlAckFailed,
	}, nil
}

// Close 立即收尾：**取消在途执行**（封口）→ 等 goroutine 退出 → 关连接池。
//
// 在途任务的处置：执行被 ctx 封口后归还失败（ctx 已取消）⇒ 任务留在
// claimed 状态，租约到期后由别的副本接管重跑（幂等闸保证副作用不重施）。
// 幂等——重复 Close（含与 CloseGraceful 混用）返回 nil，只收尾一次。
// 要「在途自然收场再退出」用 CloseGraceful。
func (c *Cluster) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	// 立即语义：封口在途（cancel 同时停 worker 与事件转发器）。
	if c.stop != nil {
		c.stop()
	}
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	if c.pool != nil {
		c.pool.Close()
	}
	return nil
}

// CloseGraceful 优雅收尾：**停止认领新任务，在途执行自然收场**（不封口），
// 全部 worker 退出后关连接池。
//
//   - 排空完成 ⇒ 返回 nil；
//   - ctx 到期仍未收场 ⇒ 回落 Close 的取消语义（在途封口、任务留待接管），
//     并返回 ctx 的错误——「没排干净」必须让调用方知道，不静默降级成成功；
//   - 幂等：已收尾（含 Close 先手）再调返回 nil。
//
// 收尾细节：worker 全部退出后才关池（在途的 Finish 要用池）；本地 Observer
// 的事件镜像在收尾瞬间可能漏最后几条——真相面在 PG 事件面，本地镜像只是
// 观测旁路。
func (c *Cluster) CloseGraceful(ctx context.Context) error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	// 排空信号：worker 不再领新活，在途的 execute 自然收场后退出循环。
	close(c.drainCh)
	drainErr := awaitGracefulDrain(ctx, "cluster.graceful_drain", "cluster",
		&c.workerWg, func() {
			if c.cancel != nil {
				c.cancel()
			}
		})
	if c.stop != nil {
		c.stop()
	}
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	if c.pool != nil {
		c.pool.Close()
	}
	return drainErr
}
