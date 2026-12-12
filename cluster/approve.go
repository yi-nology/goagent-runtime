// approve.go —— 集群形态的人工审批恢复入口。
//
// # 补的是哪一段断点
//
// 挂起等审批的会话此前被 runClaimedTask **无条件 Finish**（任务标 done）：
// 任务完成后再也认领不到，而 Cluster 又没有 Approve 入口 ⇒ 挂起的会话在
// 集群形态**无法恢复**（与单机 Session.Approve 的语义断裂，issue #81/#84
// 的实锤）。
//
// 现在：挂起 = 写 waiting 结果事件 + 归还任务（不完成）；本文件的 Approve
// 认领同一任务 → Loop.Approve 落决策 → 结果回传与任务收场同事务。与单机
// Session.Approve 共享同一条 agentloop 判据（凭 callID 精确匹配挂起调用）。
package cluster

import (
	"context"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/taskboard"
	kw "github.com/yi-nology/goagent-kernel/worker"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// Approve 落一次人工审批决策并推进挂起中的会话。
//
// 语义与单机 Session.Approve 一致：callID 必须精确匹配挂起的调用（陈旧决策
// fail-closed）；approved=true 走标准施加面执行，false 以拒绝观察回喂模型。
//
// 并发与归属：
//   - 先认领任务（taskboard 原子判据）——两个并发 Approve 只有一个赢家，
//     输家拿 ErrTaken，不会重复施加；
//   - 审批执行在**本副本**完成（不再走 worker 池）：认领已占住任务，别的
//     副本/worker 领不到；
//   - 结果回传 + 任务收场走 pgstore.Finish（同一事务）；若审批后又触发
//     下一次挂起，则写 waiting 事件并归还任务（等待下一次 Approve）。
//
// 结果读取：本方法直接返回审批后的结果；若改走事件面等待，用**调用前**捕获
// 的 ResultCursor + WaitSince——Submit 时的旧基线会先撞上挂起事件。
func (c *Cluster) Approve(ctx context.Context, sessionID, callID string, approved bool) (*agentloop.Result, error) {
	if sessionID == "" {
		return nil, errors.New("cluster: 会话 ID 不能为空")
	}
	if callID == "" {
		return nil, errors.New("cluster: 审批必须给挂起调用的 callID（空 ID 无法精确匹配）")
	}
	if c.closed.Load() {
		return nil, errors.New("cluster: 已关闭的实例不能落审批")
	}
	// 认领待审批任务：挂起时已归还（open），这里重新占住。
	task, err := c.board.Claim(ctx, taskboard.TaskID(sessionID), c.agentID,
		taskboard.ClaimRequest{TTL: c.env.leaseTTL})
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 认领待审批任务失败（未挂起 / 被占用 / 已终结）",
			"session", sessionID)
	}
	lease, err := kw.NewLeaseSession(ctx, c.board, task, kw.LeaseSessionConfig{
		TTL:           c.env.leaseTTL,
		RenewInterval: c.env.leaseTTL / 3,
		RenewTimeout:  c.env.leaseRenewTimeout,
	})
	if err != nil {
		releaseTask(ctx, c.board, c.env.leaseTTL, task.ID, task.Lease.Token)
		return nil, errors.Wrap(err, "cluster: 审批租约会话装配失败", "session", sessionID)
	}
	defer closeLease(ctx, lease, c.env.leaseTTL)

	pipe, err := pipeline.New(c.store.Effects(), c.cfg.SideEffectTTL, c.cfg.Tools)
	if err != nil {
		releaseTask(ctx, c.board, c.env.leaseTTL, task.ID, lease.Token())
		return nil, errors.Wrap(err, "cluster: 审批执行器装配工具管线失败", "session", sessionID)
	}
	loop, err := newExecLoop(c.store, pipe, c.loopSpec())
	if err != nil {
		releaseTask(ctx, c.board, c.env.leaseTTL, task.ID, lease.Token())
		return nil, errors.Wrap(err, "cluster: 审批执行器装配失败", "session", sessionID)
	}

	rctx := lease.Context()
	if c.cfg.GateIdentity != nil {
		rctx = c.cfg.GateIdentity(rctx, task)
	}
	res, runErr := loop.Approve(rctx, sessionID, callID, approved)
	if runErr != nil {
		// 决策没有落库（callID 不匹配 / 会话不在挂起态 / 存储失败）：
		// 归还任务，保持可重试。
		releaseTask(ctx, c.board, c.env.leaseTTL, task.ID, lease.Token())
		return nil, errors.Wrap(runErr, "cluster: 审批落库/续跑失败", "session", sessionID)
	}

	// 审批后又挂起（多工具逐个审批）或控制面暂停：写挂起结果并归还任务。
	if res.Status == contract.StatusWaitingApproval || res.Paused {
		publishSuspended(ctx, c.env, task, lease.Token(), res)
		return res, nil
	}

	payload, err := encodeResult(res)
	if err != nil {
		releaseTask(ctx, c.board, c.env.leaseTTL, task.ID, lease.Token())
		return nil, errors.Wrap(err, "cluster: 审批结果编码失败", "session", sessionID)
	}
	if err := c.store.Finish(ctx, pgstore.FinishRequest{
		TaskID: task.ID,
		Token:  lease.Token(),
		Event: eventbus.Event{
			SessionID:  string(task.ID),
			Type:       ResultEventType,
			Level:      "info",
			Payload:    payload,
			OccurredAt: time.Now(),
		},
	}); err != nil {
		// 整批回滚：任务保持被认领，租约到期后可被接管；审批已落库，
		// 重试会走「已收口会话」路径（Loop.Approve 报非挂起态）——由宿主
		// 以 Wait 结果为准，不重复施加（幂等闸在）。
		return nil, errors.Wrap(err, "cluster: 审批结果回传失败", "session", sessionID)
	}
	return res, nil
}

// Pending 读挂起等审批的会话（只读，不落决策）。
//
// 用途：挂起结果事件丢失（进程死在「提交 waiting 快照」与「写结果事件」之间）
// 时，宿主仍能取回 PendingCallID，再走 Approve 恢复。这里先读快照确认
// waiting，**只对 waiting 会话**调 loop.Resume（它在挂起态是纯读短路，不会执行
// 模型/工具）；非 waiting 一律拒绝，避免误触发一次执行。
//
// ★ 为什么是 Resume 而不是 Run（issue #235）：Run 与 Resume 的唯一差别是
// **要不要追加用户输入**——Run 传的是 user=&""（非 nil 指针）⇒ 竞争窗口下
// （Load 确认 waiting 之后、loop 内部 loadHistory 之前，另一方把会话推进
// 出挂起态 ⇒ 挂起短路不再触发）**空串用户消息会被追加进历史并真调一轮
// 模型**，「只读」入口改写了会话。Resume 传 user=nil ⇒ 绝不追加用户消息，
// 且终态快照会被终态检查拦下（不调模型）。
func (c *Cluster) Pending(ctx context.Context, sessionID string) (*agentloop.Result, error) {
	if sessionID == "" {
		return nil, errors.New("cluster: 会话 ID 不能为空")
	}
	if c.closed.Load() {
		return nil, errors.New("cluster: 已关闭的实例不能读挂起态")
	}
	snap, err := c.store.Snapshots().Load(ctx, sessionID)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 读会话快照失败", "session", sessionID)
	}
	if snap.Status != contract.StatusWaitingApproval {
		return nil, errors.Newf("cluster: 会话不在挂起等审批状态（%s）", snap.Status)
	}
	pipe, err := pipeline.New(c.store.Effects(), c.cfg.SideEffectTTL, c.cfg.Tools)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 读挂起态装配工具管线失败", "session", sessionID)
	}
	loop, err := newExecLoop(c.store, pipe, c.loopSpec())
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 读挂起态装配回合循环失败", "session", sessionID)
	}
	res, err := loop.Resume(ctx, sessionID)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: 读挂起态失败", "session", sessionID)
	}
	if res.Status != contract.StatusWaitingApproval {
		return nil, errors.Newf("cluster: 会话快照标记挂起但读回状态为 %s（状态不一致）", res.Status)
	}
	return res, nil
}
