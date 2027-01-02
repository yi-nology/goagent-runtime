// ownership.go —— 同一 runID 控制面操作的所有权装配（安全默认串行化）。
//
// # 它补的是哪一段
//
// Engine 的三个控制面入口（Run / Resume / ReturnTo）在同一 runID 上的并发
// 调用此前由宿主负责串行化（包文档的宿主义务段）：StoreCAS 只裁决陈旧
// 提交（ErrStaleSeq），挡不住「两个入口各自 loadState 出一份状态、并发
// 推进互相覆盖」——先提交者说了算，后来的推进被当作陈旧丢掉，静默、
// 无事件、无错误可观测。
//
// 本文件把「必须记得自己加串行化」变成「默认就是对的」：@@RunOwner@@ 在
// 每个入口执行前先取得该 runID 的**租约**（kernel taskboard 判据单源——
// 认领原子、令牌由存储铸造、过期接管、迟到释放凭 ErrLeaseLost 拒收），
// 持有期间独占，收场释放；持有者崩溃（不释放）时租约到期后他人可接管，
// 陈旧提交仍被 StoreCAS 拒绝——接管语义与 StoreCAS 各守各的正确性。
//
// # 判据单源，本文件不写第二份
//
// 租约的判定面**全部**来自 kernel：@@RunGate@@ 只是把「拿/还租约」投影成
// runID 粒度的窄接缝，实现落在 kernel 的 @@taskboard.Board@@ 之上：
//
//   - @@MemoryRunGate@@：进程内形态——kernel coord 的 BoardAdapter +
//     MemoryBackend（判定逻辑与跨进程形态**同一份**；内存后端只对单进程
//     成立，不得当生产协调存储）；
//   - @@BoardRunGate@@：宿主任意 taskboard.Board（pgstore / sqliteadapter
//     参考实现，或宿主自己的实现）。
//
// # 边界（说在前面，不用宿主踩了才知道）
//
//   - **所有权闸的任务板必须独用**：不要与 cluster 的派发板共用一份
//     Board——cluster 的认领路径会认领板上**一切**非终态且未活持有的任务
//     （cluster/worker.go 的 claimReadyTask 无任务类别概念），闸的租约任务
//     会被空闲 worker 当作业抢走。独立表 / 独立 schema / 独立库任选其一。
//   - **TTL 与入口时长的量纲要对齐**：TTL 太短，慢入口会被他人误接管
//     （接管后双方都推进，StoreCAS 拒掉败者——正确性不破，但工作重做）；
//     太长则崩溃后的接管等待变久。宿主按最长入口时长留余量选择。
//   - **跨进程独占只在共享存储的 Board 上成立**：MemoryRunGate 只对同一
//     进程内的并发入口有效。
package workflow

import (
	"context"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"
	oekitflow "github.com/oekit/core/workflow"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/coord"
	"github.com/yi-nology/goagent-kernel/taskboard"
)

// ErrRunTaken 同一 runID 的所有权被其他执行者持有且租约未过期。
//
// 它是**可判原因**不是失败伪装：拿不到所有权就明说（等待语义由
// RunOwnerOptions.Wait 配置），不静默丢弃、不假装成功。判定走 errors.Is；
// 包装链里保留底层 taskboard.ErrTaken（被谁持有看 Board 的 List）。
var ErrRunTaken = errors.New("workflow: 同一 runID 的所有权被其他执行者持有（租约未过期）")

// RunGate 每 runID 的所有权闸接缝。
//
// 判据单源：实现落在 kernel taskboard.Board 之上（本文件的两个构造子），
// 宿主自带 Board 时也走同一条路。Acquire 返回的租约持有期间独占该 runID；
// 被他人活持有（ErrTaken）时返回包装了 @@ErrRunTaken@@ 的错误。
type RunGate interface {
	// Acquire 取得 runID 的独占租约（TTL 由存储按自己的时钟推算到期时刻）。
	Acquire(ctx context.Context, runID string, ttl time.Duration) (RunLease, error)
}

// RunLease 一次所有权认领的凭证（凭它归还；不认内容）。
type RunLease interface {
	// Release 归还所有权。租约已被接管（过期后他人认领）⇒ 底层
	// taskboard.ErrLeaseLost——归还失败不影响接管者，属预期结果。
	Release(ctx context.Context) error
}

// leaseTaskPrefix 所有权闸任务的 ID 前缀：闸任务与宿主业务任务共用一份
// Board 的存储时（不推荐——见包级边界说明），前缀让两类任务在 List 里可辨。
const leaseTaskPrefix = "runown/"

// leaseTaskID 所有权闸任务的 ID。一个 runID 一条任务（只认领 / 归还，
// 永不落终态——运行可 Reopen/Rerun，所有权没有「做完」这回事）。
func leaseTaskID(runID string) taskboard.TaskID {
	return taskboard.TaskID(leaseTaskPrefix + runID)
}

// BoardGate @@RunGate@@ 的 Board 适配：kernel taskboard 判据的直接投影。
type BoardGate struct {
	board taskboard.Board
	agent taskboard.AgentID
}

// BoardRunGate 用宿主的 Board 装配所有权闸（pgstore / sqliteadapter 参考
// 实现，或宿主自己的实现）。**板必须独用**：不要传 cluster 的派发板。
func BoardRunGate(board taskboard.Board, agent taskboard.AgentID) (*BoardGate, error) {
	if board == nil {
		return nil, errors.New("workflow: 所有权闸缺 Board（nil Board = 租约无处落）")
	}
	if agent == "" {
		return nil, errors.New("workflow: 所有权闸缺执行者身份（空 agent 无法辨认知领者）")
	}
	return &BoardGate{board: board, agent: agent}, nil
}

// Acquire 认领所有权。闸任务不存在时先登记（Board 的登记形态不一：
// pgstore 是 Submit（open 幂等）、coord / sqliteadapter 是 Seed——按此顺序
// 探测；都不支持时如实报错，不静默放行）。
func (g *BoardGate) Acquire(ctx context.Context, runID string, ttl time.Duration) (RunLease, error) {
	id := leaseTaskID(runID)
	t, err := g.board.Claim(ctx, id, g.agent, taskboard.ClaimRequest{TTL: ttl})
	if errors.Is(err, taskboard.ErrNotFound) {
		if serr := g.ensureTask(ctx, id); serr != nil && !errors.Is(serr, taskboard.ErrTaken) {
			return nil, errors.Wrap(serr, "所有权闸任务登记失败", "run_id", runID)
		}
		// Submit 撞上 ErrTaken（登记与认领竞争，对方已抢到）不拦：
		// 下面的 Claim 会给出同一结论——判定只读认领面这一处。
		t, err = g.board.Claim(ctx, id, g.agent, taskboard.ClaimRequest{TTL: ttl})
	}
	if err != nil {
		if errors.Is(err, taskboard.ErrTaken) {
			return nil, errors.Wrap(ErrRunTaken, "同一 runID 的所有权被他人持有", "run_id", runID, "holder", string(g.agent))
		}
		return nil, errors.Wrap(err, "所有权认领失败", "run_id", runID)
	}
	return &boardLease{board: g.board, id: id, token: t.Lease.Token}, nil
}

// ensureTask 登记闸任务（首次认领撞 ErrNotFound 时）。Submit 优先（语义
// 有「同 id 且已排队 ⇒ 幂等」的口径），Seed 兜底（coord / sqliteadapter
// 的登记面；两者都只在 ErrNotFound 路径上被调，不会改写已有任务）。
func (g *BoardGate) ensureTask(ctx context.Context, id taskboard.TaskID) error {
	seed := taskboard.Task{ID: id, State: taskboard.StateOpen, Title: "workflow 所有权闸 " + string(id)}
	if r, ok := g.board.(interface {
		Submit(context.Context, taskboard.Task) error
	}); ok {
		return r.Submit(ctx, seed)
	}
	if r, ok := g.board.(interface {
		Seed(...taskboard.Task)
	}); ok {
		r.Seed(seed)
		return nil
	}
	return errors.New("Board 不支持任务登记（Submit/Seed 都没有）：宿主须预先登记闸任务，或换用带登记面的 Board")
}

// boardLease 一次认领的凭证。Release 只认闸铸造的令牌（kernel 判据：
// 令牌不匹配 ⇒ ErrLeaseLost，输家的迟到释放放不掉赢家的闸）。
type boardLease struct {
	board taskboard.Board
	id    taskboard.TaskID
	token string
}

func (l *boardLease) Release(ctx context.Context) error {
	// Release 只认 token、不判有效期（kernel 契约）：过期持有者的归还是
	// 自愿放弃，不产生错误结论。
	return l.board.Release(ctx, l.id, l.token)
}

// MemoryRunGate 进程内形态的所有权闸：kernel coord 的 BoardAdapter +
// MemoryBackend（租约判定逻辑与跨进程形态同一份；内存后端的原子性来自
// 进程内互斥锁，只对单进程成立，不得当生产协调存储——coord 包文档原话）。
func MemoryRunGate(agent taskboard.AgentID) (RunGate, error) {
	if agent == "" {
		return nil, errors.New("workflow: 所有权闸缺执行者身份（空 agent 无法辨认知领者）")
	}
	board, err := coord.NewBoardAdapter(coord.NewMemoryBackend())
	if err != nil {
		return nil, errors.Wrap(err, "workflow: 内存所有权闸装配失败")
	}
	return BoardRunGate(board, agent)
}

// RunOwnerOptions 所有权装配选项。
type RunOwnerOptions struct {
	// TTL 单次入口（Run / Resume / ReturnTo）持有的租约时长。必须为正：
	// 零值在 kernel 口径里是「不限期」，持有者崩了会留下一把永久占用。
	// 量纲：数倍于最长入口的预期时长（太短 ⇒ 慢入口被误接管后工作重做；
	// 太长 ⇒ 崩溃后的接管等待变久）。
	TTL time.Duration
	// Wait 拿不到所有权时最多等多久。零值 = fail fast（立刻 ErrRunTaken）；
	// 正值 = 按 Poll 间隔轮询认领，超时后返回 ErrRunTaken。
	Wait time.Duration
	// Poll 等待模式的轮询间隔（<=0 = 200ms）。
	Poll time.Duration
	// OnReleaseError 收场释放失败的宿主回调；nil = 静默（ErrLeaseLost 属
	// 预期——已被接管；其余错误回调可见，不做静默吞）。
	OnReleaseError func(err error)
}

// RunOwner Engine 控制面入口的所有权装配：签名与 Engine 一致，行为多一层
// 「先拿租约再推进，收场释放」。Engine 本体的语义零改动（穿透可用：
// @@RunOwner.Engine@@）。
type RunOwner struct {
	engine *Engine
	gate   RunGate
	ttl    time.Duration
	wait   time.Duration
	poll   time.Duration
	onRel  func(err error)
}

// NewRunOwner 装配所有权层。TTL 必须为正（理由见 RunOwnerOptions.TTL）。
func NewRunOwner(engine *Engine, gate RunGate, opts RunOwnerOptions) (*RunOwner, error) {
	if engine == nil {
		return nil, errors.New("workflow: 所有权装配缺执行器（nil Engine = 没有可代理的入口）")
	}
	if gate == nil {
		return nil, errors.New("workflow: 所有权装配缺闸（nil Gate = 没有串行化）")
	}
	if opts.TTL <= 0 {
		return nil, errors.New("workflow: 所有权租约 TTL 必须为正（零值 = 不限期 = 崩溃后永久占用）")
	}
	poll := opts.Poll
	if poll <= 0 {
		poll = 200 * time.Millisecond
	}
	return &RunOwner{engine: engine, gate: gate, ttl: opts.TTL, wait: opts.Wait, poll: poll, onRel: opts.OnReleaseError}, nil
}

// Engine 穿透到底层执行器（kernel 判据穿透可用；绕过装配的入口 = 宿主
// 自证串行化，与包文档此前的宿主义务同一句话）。
func (o *RunOwner) Engine() *Engine { return o.engine }

// Run 见 Engine.Run；前置一层所有权认领。
func (o *RunOwner) Run(ctx context.Context, runID string, input Values) (*Result, error) {
	return o.withLease(ctx, runID, func() (*Result, error) {
		return o.engine.Run(ctx, runID, input)
	})
}

// Resume 见 Engine.Resume；前置一层所有权认领。
func (o *RunOwner) Resume(ctx context.Context, runID, token string, approved bool, decision []byte) (*Result, error) {
	return o.withLease(ctx, runID, func() (*Result, error) {
		return o.engine.Resume(ctx, runID, token, approved, decision)
	})
}

// ReturnTo 见 Engine.ReturnTo；前置一层所有权认领。
func (o *RunOwner) ReturnTo(ctx context.Context, runID, token, targetNode string, decision []byte) (*Result, error) {
	return o.withLease(ctx, runID, func() (*Result, error) {
		return o.engine.ReturnTo(ctx, runID, token, targetNode, decision)
	})
}

// RunAsync 见 Engine.RunAsync；所有权认领发生在异步执行体内——拿不到的
// 结论经 Future.Wait 返回（异步只是「谁来等」的差别，不是第二种执行语义）。
func (o *RunOwner) RunAsync(ctx context.Context, runID string, input Values) *Future {
	f := &Future{}
	async := oekitflow.NewAsync(1)
	async.Add(runnableFunc(func(runCtx context.Context) error {
		res, err := o.Run(runCtx, runID, input)
		f.mu.Lock()
		f.res, f.err = res, err
		f.mu.Unlock()
		return nil
	}))
	f.inner = async.RunAsync(ctx)
	return f
}

// withLease 认领 → 执行 → 收场释放。释放用与调用方 ctx 解绑的上下文：
// 入口因超时/取消失败时租约也要还回去，否则要等 TTL 自然过期。
func (o *RunOwner) withLease(ctx context.Context, runID string, step func() (*Result, error)) (*Result, error) {
	lease, err := o.acquire(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer func() {
		// 释放用与调用方取消**解绑但保留 values 与观测富化**的上下文
		// （async.DetachedContext 家规形态）——裸 WithoutCancel 会把 values
		// 与富化一起丢在门外。
		if rerr := lease.Release(async.DetachedContext(ctx)); rerr != nil && o.onRel != nil {
			o.onRel(rerr)
		}
	}()
	return step()
}

// acquire 拿租约：fail fast（Wait=0）或轮询等待（Wait>0）。只有
// ErrRunTaken 可等——其余错误（存储故障等）原样上抛。
//
// 轮询节拍与超时/取消交由 oekit/concurrency/retry.Poll 承接（零 timer 泄漏）。
// 用尽（超时）或被取消时返回**最后一次**的 ErrRunTaken——判据仍落在
// ErrRunTaken 上（取消不伪装成取消）。
func (o *RunOwner) acquire(ctx context.Context, runID string) (RunLease, error) {
	var (
		lease   RunLease
		lastErr error
	)
	err := retry.Poll(ctx, o.poll, o.wait, func() (bool, error) {
		l, err := o.gate.Acquire(ctx, runID, o.ttl)
		if err == nil {
			lease = l
			return true, nil
		}
		lastErr = err
		if !errors.Is(err, ErrRunTaken) {
			return false, err // 只有 ErrRunTaken 可等——其余错误原样上抛
		}
		return false, nil
	})
	if err == nil {
		return lease, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, err
}
