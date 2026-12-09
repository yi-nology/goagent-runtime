// workflow.go —— Workflow 面的高层 Facade（runtime#182）：把 workflow /
// 存储 / 执行所有权 / 事件观测的正确装配蒸馏为宿主最小接入面。
//
// # 它补的是哪一段
//
// runtime 包的定位是「Loop/Workflow/存储/事件 的接线与默认口径」，此前
// 只有 Loop 面兑现（NewEmbedded / NewStandalone）。workflow 面宿主要从
// Config/Store/绑定/所有权逐件拼——每一件都对，但没有任何入口把它们
// **默认装配对**。本文件补这一等面：
//
//	wf, _ := runtime.NewWorkflow(runtime.WorkflowConfig{})   // 内存形态
//	app, _ := wf.Bind(graph)                                 // 定义图
//	res, _ := app.Run(ctx, "run-1", input)                   // 执行（→ 挂起）
//	res, _ = app.Resume(ctx, "run-1", res.PendingToken, true, nil) // 审批恢复
//
// 默认即正确：
//
//   - **执行所有权串行化默认开**（#172 的 RunOwner；同一 runID 的并发入口
//     默认安全，拿不到所有权得到 ErrRunTaken）——显式关（OwnershipDisabled）
//     或显式换闸（RunGate，跨进程形态注入 BoardRunGate）都看得见；
//   - 存储三形态（内存 / SQLite / PG）同一构造面同一 API；
//   - PG / SQLite 形态事件随快照单事务落库（Joint），内存形态裸广播；
//   - 未装配的可选组件**显式降级并写明**（Report() 可查），不静默缺失。
//
// # 边界
//
//   - 不做万能 Config：提示词、工具、模型仍全由宿主注入（本面不碰 Loop）；
//   - 不隐藏 kernel 判据：app.Engine() 穿透可用，facade 只是默认装配；
//   - 所有权闸默认是**进程内**形态（MemoryRunGate）；跨进程独占要宿主显式
//     注入 BoardRunGate（独用任务板，勿与 cluster 派发板共用）；
//   - cluster（多副本）形态走 cluster 包的认领层（同一判据的分布式形态），
//     本面不重复装配。
//
// 本文件是 runtime 包 additive 面（runtime#182）；包级定级标记在 runtime.go
// （一包恰好一处）。
package runtime

import (
	"context"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/observe"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/storage"
	"github.com/yi-nology/goagent-runtime/storage/sqlitestore"
	"github.com/yi-nology/goagent-runtime/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultOwnershipTTL facade 默认的所有权租约时长（单次控制面入口的持有
// 上界）。量纲：数倍于最长入口的预期时长——太短慢入口会被误接管（工作
// 重做），太长崩溃后的接管等待变久。
const DefaultOwnershipTTL = 5 * time.Minute

// WorkflowBackend Workflow 面的存储形态（三形态同一构造面同一 API）。
type WorkflowBackend struct {
	// Kind 形态类别（封闭词表；未知类别装配期拒绝——不静默回落内存）。
	// 一般用 WorkflowMemory / WorkflowSQLite / WorkflowPG 构造，不手填。
	Kind WorkflowBackendKind

	// SQLite 形态：库文件路径。
	SQLitePath string
	// PG 形态：连接串与 schema（schema 由 EnsureSchema 幂等建表）。
	PGDSN    string
	PGSchema string
}

// WorkflowBackendKind 存储形态类别（封闭词表；未知类别装配期拒绝）。
type WorkflowBackendKind string

const (
	// WorkflowBackendMemory 内存形态：单进程，零外部依赖（缺省零值）。
	WorkflowBackendMemory WorkflowBackendKind = "memory"
	// WorkflowBackendSQLite SQLite 单文件持久化（本机服务场景）。
	WorkflowBackendSQLite WorkflowBackendKind = "sqlite"
	// WorkflowBackendPG PostgreSQL（多副本共享形态走 cluster 包，本形态
	// 面向单副本 + PG 持久化 / 跨进程所有权）。
	WorkflowBackendPG WorkflowBackendKind = "pg"
)

// WorkflowMemory 内存形态（缺省）。
func WorkflowMemory() WorkflowBackend { return WorkflowBackend{Kind: WorkflowBackendMemory} }

// WorkflowSQLite SQLite 单文件形态。
func WorkflowSQLite(path string) WorkflowBackend {
	return WorkflowBackend{Kind: WorkflowBackendSQLite, SQLitePath: path}
}

// WorkflowPG PG 形态（dsn + schema）。
func WorkflowPG(dsn, schema string) WorkflowBackend {
	return WorkflowBackend{Kind: WorkflowBackendPG, PGDSN: dsn, PGSchema: schema}
}

// WorkflowConfig Workflow Facade 装配面。
type WorkflowConfig struct {
	// Backend 存储形态；零值 = 内存形态。
	Backend WorkflowBackend
	// Artifacts 产物引用接缝（可选；nil = 摘要失效判定禁用——Rerun 保留
	// 旧行为，这是**显式降级**不是默认配置，Report() 写明）。
	Artifacts workflow.ArtifactBinder
	// GateWorkspace 人工闸挂起期间的工作区策略（可选；nil = 禁用，Report()
	// 写明）。
	GateWorkspace workflow.GateWorkspace
	// RunGate 所有权闸（可选；nil = 进程内形态 MemoryRunGate）。跨进程独占
	// 在此注入 BoardRunGate（任务板必须独用，勿与 cluster 派发板共用）。
	RunGate workflow.RunGate
	// OwnershipDisabled 显式关闭所有权串行化（默认开；关闭后同一 runID 的
	// 并发入口由宿主自证串行化，Report() 写明）。
	OwnershipDisabled bool
	// OwnershipTTL 所有权租约时长；零值 = DefaultOwnershipTTL。
	OwnershipTTL time.Duration
	// Observer 事件观测回调；nil = 不出事件给宿主（总线仍可用：Bus()）。
	Observer observe.Sink
}

// Workflow Workflow 面的 Facade：存储 / 事件 / 所有权 / 可选接缝一次装对，
// Bind(graph) 即得带所有权串行化的执行入口。
type Workflow struct {
	cfg      WorkflowConfig
	provider storage.Provider
	store    checkpoint.StoreCAS
	joint    workflow.JointCommitter
	bus      *eventbus.Bus
	gate     workflow.RunGate
	ttl      time.Duration
	closeFn  func() error
	stop     func()
	closed   bool
}

// NewWorkflow 装配 Workflow Facade（装配期校验，fail fast）。
func NewWorkflow(cfg WorkflowConfig, opts ...Option) (*Workflow, error) {
	a := &assembly{}
	for _, o := range opts {
		o(a)
	}
	w := &Workflow{cfg: cfg, stop: func(){}}

	// 存储形态：宿主注入（WithStorage）优先——测试与多 facade 共享同一存储
	// 的场景；否则按 Backend 词表分派（未知类别拒绝，不静默回落内存）。
	switch {
	case a.storage != nil:
		w.provider = a.storage
	case cfg.Backend.Kind == "" || cfg.Backend.Kind == WorkflowBackendMemory:
		w.provider = storage.NewMem()
	case cfg.Backend.Kind == WorkflowBackendSQLite:
		if cfg.Backend.SQLitePath == "" {
			return nil, errors.New("workflow facade: SQLite 形态必须给库文件路径（空路径 = 匿名库，历史无处可寻）")
		}
		sq, err := sqlitestore.Open(context.Background(), cfg.Backend.SQLitePath)
		if err != nil {
			return nil, errors.Wrap(err, "workflow facade: 打开 SQLite 失败")
		}
		w.provider = sq
		w.closeFn = sq.Close
	case cfg.Backend.Kind == WorkflowBackendPG:
		if cfg.Backend.PGDSN == "" {
			return nil, errors.New("workflow facade: PG 形态必须给连接串（空 DSN = 无处落快照）")
		}
		pcfg, err := pgxpool.ParseConfig(cfg.Backend.PGDSN)
		if err != nil {
			return nil, errors.Wrap(err, "workflow facade: 解析 PG 连接串失败")
		}
		schema := cfg.Backend.PGSchema
		if schema == "" {
			schema = "public"
		}
		pcfg.ConnConfig.RuntimeParams["search_path"] = schema
		pool, err := pgxpool.NewWithConfig(context.Background(), pcfg)
		if err != nil {
			return nil, errors.Wrap(err, "workflow facade: 连接 PG 失败")
		}
		if err := pgstore.EnsureSchema(context.Background(), pool, schema); err != nil {
			pool.Close()
			return nil, errors.Wrap(err, "workflow facade: 建参考表失败", "schema", schema)
		}
		st := pgstore.NewStore(pool)
		// PG 形态不走 storage.Provider 门面（pgstore.Store 自带
		// Snapshots/Events/Joint 三脸，cluster 同款消费）——直接接三脸。
		w.store = st.Snapshots()
		w.joint = st
		w.closeFn = func() error { pool.Close(); return nil }
	default:
		return nil, errors.Newf("workflow facade: 未知的存储形态 %q（词表：memory / sqlite / pg）", string(cfg.Backend.Kind))
	}
	if w.provider != nil {
		if w.provider.Checkpoints() == nil {
			return nil, errors.New("workflow facade: 存储面不完整（缺快照面）")
		}
		w.store = w.provider.Checkpoints()
	}
	if w.store == nil {
		return nil, errors.New("workflow facade: 存储面不完整（缺快照面）")
	}

	// 事件面：总线恒有（Bus() 读面）；联合提交按存储能力启用——
	// 事件随快照单事务落库（孤儿事件/终态事件丢失的崩溃窗口结构闭合）。
	// PG 形态在分派处已直连三脸（joint 恒有）。
	w.bus = eventbus.New()
	if j, ok := w.provider.(storage.JointCommitter); ok && w.provider.Events() != nil {
		w.joint = j
	}
	if cfg.Observer != nil {
		w.stop = observe.Attach(context.Background(), w.bus, cfg.Observer)
	}

	// 所有权：默认开（进程内形态）；显式关 / 显式换闸都保留在装配事实里。
	w.ttl = cfg.OwnershipTTL
	if w.ttl <= 0 {
		w.ttl = DefaultOwnershipTTL
	}
	switch {
	case cfg.OwnershipDisabled:
		w.gate = nil
	case cfg.RunGate != nil:
		w.gate = cfg.RunGate
	default:
		g, err := workflow.MemoryRunGate("workflow-facade")
		if err != nil {
			return nil, err
		}
		w.gate = g
	}
	return w, nil
}

// Bind 定义图并装配执行入口（所有权串行化按装配事实生效）。
// 同一 facade 可 Bind 多张图（不同工作流定义）；同一张图重复 Bind 返回
// 新入口（Engine 无共享态，快照真相在存储里）。
func (w *Workflow) Bind(graph *workflow.Graph) (*WorkflowApp, error) {
	if w.closed {
		return nil, errors.New("workflow facade 已关闭（Close 之后不接受新执行）")
	}
	eng, err := workflow.New(workflow.Config{
		Store:         w.store,
		Joint:         w.joint,
		Bus:           w.bus,
		Artifacts:     w.cfg.Artifacts,
		GateWorkspace: w.cfg.GateWorkspace,
	}, graph)
	if err != nil {
		return nil, err
	}
	app := &WorkflowApp{facade: w, engine: eng}
	if w.gate != nil {
		owner, err := workflow.NewRunOwner(eng, w.gate, workflow.RunOwnerOptions{TTL: w.ttl})
		if err != nil {
			return nil, err
		}
		app.owner = owner
	}
	return app, nil
}

// Bus 事件总线读面（Subscribe 即得事件流；观测回调另见 WorkflowConfig.Observer）。
func (w *Workflow) Bus() *eventbus.Bus { return w.bus }

// Store 快照存储读面（Status/Plan 之外的宿主自读入口；kernel 判据穿透）。
func (w *Workflow) Store() checkpoint.StoreCAS { return w.store }

// Report 装配事实报告：默认装配与显式降级的可查出口（写明，不静默缺失）。
// 其余可选接缝（Artifacts / GateWorkspace）的启停由 workflow.Config 的 nil
// 语义决定（引擎侧旧行为不变）；所有权是默认开的组件，故在此单独报明。
func (w *Workflow) Report() string {
	switch {
	case w.cfg.OwnershipDisabled:
		return "ownership=disabled（宿主自证串行化）"
	case w.cfg.RunGate != nil:
		return "ownership=custom-gate（宿主注入闸）"
	default:
		return "ownership=on（进程内闸，TTL " + w.ttl.String() + "）"
	}
}

// Close 收尾：停观测转发、关存储。幂等。
func (w *Workflow) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	w.stop()
	if w.closeFn != nil {
		return w.closeFn()
	}
	return nil
}

// WorkflowApp 一次 Bind 的执行入口：签名与 workflow.Engine 一致，行为多
// 一层默认装配（所有权串行化按 facade 装配事实生效）。kernel 判据穿透：
// Engine()。
type WorkflowApp struct {
	facade *Workflow
	engine *workflow.Engine
	owner  *workflow.RunOwner
}

// Engine 穿透到底层执行器（kernel 判据穿透可用）。
func (a *WorkflowApp) Engine() *workflow.Engine { return a.engine }

// Run 执行或续跑（所有权开时 = RunOwner.Run；显式关时直通 Engine——
// 降级形态，Report() 写明）。
func (a *WorkflowApp) Run(ctx context.Context, runID string, input workflow.Values) (*workflow.Result, error) {
	if a.owner != nil {
		return a.owner.Run(ctx, runID, input)
	}
	return a.engine.Run(ctx, runID, input)
}

// Resume 审批恢复（同上分派）。
func (a *WorkflowApp) Resume(ctx context.Context, runID, token string, approved bool, decision []byte) (*workflow.Result, error) {
	if a.owner != nil {
		return a.owner.Resume(ctx, runID, token, approved, decision)
	}
	return a.engine.Resume(ctx, runID, token, approved, decision)
}

// ReturnTo 退回指定节点（同上分派）。
func (a *WorkflowApp) ReturnTo(ctx context.Context, runID, token, targetNode string, decision []byte) (*workflow.Result, error) {
	if a.owner != nil {
		return a.owner.ReturnTo(ctx, runID, token, targetNode, decision)
	}
	return a.engine.ReturnTo(ctx, runID, token, targetNode, decision)
}

// RunAsync 异步执行（同上分派；异步只是「谁来等」的差别）。
func (a *WorkflowApp) RunAsync(ctx context.Context, runID string, input workflow.Values) *workflow.Future {
	if a.owner != nil {
		return a.owner.RunAsync(ctx, runID, input)
	}
	return a.engine.RunAsync(ctx, runID, input)
}

// Status 运行状态读面（直通 Engine——读面无所有权问题）。
func (a *WorkflowApp) Status(ctx context.Context, runID string) (workflow.RunStatus, error) {
	return a.engine.Status(ctx, runID)
}

// Plan 下一步执行计划读面（直通 Engine）。
func (a *WorkflowApp) Plan(ctx context.Context, runID string) (workflow.Plan, error) {
	return a.engine.Plan(ctx, runID)
}

// Rerun 显式重跑（直通 Engine——重跑按产物摘要失效的判据在 Engine 里，
// facade 不包也不改）。
func (a *WorkflowApp) Rerun(ctx context.Context, runID string, nodeIDs ...string) (*workflow.Result, error) {
	return a.engine.Rerun(ctx, runID, nodeIDs...)
}
