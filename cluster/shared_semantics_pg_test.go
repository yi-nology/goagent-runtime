package cluster_test

// shared_semantics_pg_test.go —— 共享语义跨执行面对账的**真 PG 形态**
// （issue #176）。
//
// 内存形态（cluster/shared_semantics_test.go）对账的是两侧共享的语义内核；
// 本文件对账的是**只有真 PG 才有的那部分**：跨副本的认领/租约/收场同事务
// 与快照序号跨进程单调判据。
//
// # 为什么落在 cluster 包下
//
// CI 的 integration 作业只跑两个包（./pgstore/ 与 ./cluster/）⇒ 本文件放在
// cluster/ 下才会被那条作业真跑到；放在别的包里就只是「本地跑过」。
//
// # 跳过口径
//
// 没有 GAK_PGREF_DSN 时**显式跳过并写明起法**（requireDSN），不伪造结果。

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/workflow"
)

// pgSharedWorkflowStore 建一个独立 schema 的 PG 快照存储（workflow 面用）。
//
// 与 workflow/pg_test.go 的 pgSnapStore 同一份口径（独立 schema、用完拆掉），
// 但放在本包内——cluster 包的测试不能 import workflow 包的内部测试夹具。
func pgSharedWorkflowStore(t *testing.T, dsn string) checkpoint.StoreCAS {
	t.Helper()
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	t.Cleanup(admin.Close)
	schema, err := pgstore.NewSchema(ctx, admin)
	if err != nil {
		t.Fatalf("建 schema 失败: %v", err)
	}
	t.Cleanup(func() { _ = pgstore.DropSchema(context.Background(), admin, schema) })
	if err := pgstore.EnsureSchema(ctx, admin, schema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("解析 DSN 失败: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("建连接池失败: %v", err)
	}
	t.Cleanup(pool.Close)
	return pgstore.NewStore(pool).Snapshots()
}

// pgSharedGateGraph 人工闸图（两侧用同一形状的输入：挂起 → 决策 → 收口）。
func pgSharedGateGraph(t *testing.T) *workflow.Graph {
	t.Helper()
	g, err := workflow.NewGraph(workflow.GateNode("approve", workflow.Gate{
		Prompt: "请审批",
		OnDecision: func(context.Context, workflow.Input, bool, []byte) (workflow.Values, error) {
			return workflow.Values{"ok": workflow.Bool(true)}, nil
		},
	}))
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	return g
}

// TestPGSharedSuspensionAndStaleDecisionAcrossFaces 真 PG 双面挂起/陈旧拒绝
// 对账：同一条挂起语义，两侧的判据同款——
//
//   - 挂起是非终态（waiting_approval）；
//   - 恢复锚点必须精确匹配（workflow: token；cluster: callID）；
//   - 陈旧锚点 fail-closed：不落决策、不施加副作用、原挂起仍可恢复；
//   - 正确锚点恢复后两侧收口到同一终态口径（succeeded）。
func TestPGSharedSuspensionAndStaleDecisionAcrossFaces(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()

	// ── workflow 面（真 PG 快照面）──
	store := pgSharedWorkflowStore(t, dsn)
	eng, err := workflow.New(workflow.Config{Store: store}, pgSharedGateGraph(t))
	if err != nil {
		t.Fatalf("装配 workflow 执行器失败: %v", err)
	}
	wres, err := eng.Run(ctx, "pg-shared-gate", nil)
	if err != nil {
		t.Fatalf("workflow 挂起不应是错误: %v", err)
	}
	if wres.Status != contract.StatusWaitingApproval {
		t.Fatalf("workflow 挂起状态不对: %s", wres.Status)
	}
	if contract.IsTerminalStatus(wres.Status) {
		t.Fatalf("workflow 挂起不得是终态: %s", wres.Status)
	}
	if wres.PendingToken == "" {
		t.Fatalf("workflow 挂起缺恢复锚点（token）")
	}
	if _, err := eng.Resume(ctx, "pg-shared-gate", "wrong-token", true, nil); !errors.Is(err, workflow.ErrStaleDecision) {
		t.Fatalf("workflow 陈旧令牌必须被拒（ErrStaleDecision）: %v", err)
	}
	wstat, err := eng.Status(ctx, "pg-shared-gate")
	if err != nil {
		t.Fatalf("读 workflow 状态失败: %v", err)
	}
	if wstat.Status != contract.StatusWaitingApproval {
		t.Fatalf("workflow 陈旧决策后仍应挂起: %s", wstat.Status)
	}
	wres2, err := eng.Resume(ctx, "pg-shared-gate", wres.PendingToken, true, nil)
	if err != nil {
		t.Fatalf("workflow 正确令牌恢复失败: %v", err)
	}
	if wres2.Status != contract.StatusSucceeded {
		t.Fatalf("workflow 恢复后终态口径不对: %s", wres2.Status)
	}

	// ── cluster 面（真 PG 多副本形态）──
	schema := testSchema(t, dsn)
	var applied atomic.Int64
	c := newApprovalCluster(t, dsn, schema, &applied)
	const sessionID = "pg-shared-approve"
	if err := c.Submit(ctx, sessionID, "执行需要审批的变动"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	cres, err := c.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待挂起结果失败: %v", err)
	}
	if cres.Status != agentloop.StatusAwaitingApproval {
		t.Fatalf("cluster 挂起状态不对: %s", cres.Status)
	}
	if contract.IsTerminalStatus(cres.Status) {
		t.Fatalf("cluster 挂起不得是终态: %s", cres.Status)
	}
	if cres.PendingCallID == "" {
		t.Fatalf("cluster 挂起缺恢复锚点（callID）")
	}
	// 陈旧 callID：fail-closed（不落决策、不施加副作用、任务归还可重试）。
	if _, err := c.Approve(ctx, sessionID, "wrong-call-id", true); err == nil {
		t.Fatalf("cluster 陈旧 callID 必须被拒")
	}
	if applied.Load() != 0 {
		t.Fatalf("cluster 陈旧决策不得施加副作用: %d", applied.Load())
	}
	if task := boardTask(t, c, sessionID); task.State != taskboard.StateOpen {
		t.Fatalf("cluster 陈旧决策后任务应归还 open: %+v", task)
	}
	// 正确 callID：恢复后收口到同一终态口径，副作用恰一次。
	cres2, err := c.Approve(ctx, sessionID, cres.PendingCallID, true)
	if err != nil {
		t.Fatalf("cluster 审批失败: %v", err)
	}
	if cres2.Status != contract.StatusSucceeded {
		t.Fatalf("cluster 恢复后终态口径不对: %s", cres2.Status)
	}
	if applied.Load() != 1 {
		t.Fatalf("cluster 恢复后副作用应恰施加一次: %d", applied.Load())
	}
}

// TestPGSharedConcurrentDecisionSingleWinnerAcrossFaces 真 PG 双面并发单赢家
// 对账：同一挂起被两个执行体同时决策，两侧都只有一个赢家——
//
//   - workflow 面：快照序号跨进程单调（kernel 的 StoreCAS），输家拿
//     ErrStaleSeq / ErrNotAwaiting；
//   - cluster 面：任务认领原子（kernel 的 taskboard），输家拿
//     ErrTaken / ErrTerminal；
//
// 两侧的终态都不被输家覆盖。
func TestPGSharedConcurrentDecisionSingleWinnerAcrossFaces(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()

	// ── workflow 面 ──
	store := pgSharedWorkflowStore(t, dsn)
	g := pgSharedGateGraph(t)
	engA, err := workflow.New(workflow.Config{Store: store}, g)
	if err != nil {
		t.Fatalf("装配 workflow 执行器失败: %v", err)
	}
	engB, err := workflow.New(workflow.Config{Store: store}, g)
	if err != nil {
		t.Fatalf("装配 workflow 执行器失败: %v", err)
	}
	const runID = "pg-shared-race"
	wres, err := engA.Run(ctx, runID, nil)
	if err != nil {
		t.Fatalf("workflow 挂起失败: %v", err)
	}
	if wres.Status != contract.StatusWaitingApproval || wres.PendingToken == "" {
		t.Fatalf("workflow 没有进入挂起态: %+v", wres)
	}
	type wfOutcome struct {
		err error
	}
	wout := make(chan wfOutcome, 2)
	for _, eng := range []*workflow.Engine{engA, engB} {
		eng := eng
		go func() {
			_, e := eng.Resume(ctx, runID, wres.PendingToken, true, nil)
			wout <- wfOutcome{err: e}
		}()
	}
	var okCount, errCount int
	for i := 0; i < 2; i++ {
		got := <-wout
		if got.err == nil {
			okCount++
			continue
		}
		errCount++
		if !errors.Is(got.err, checkpoint.ErrStaleSeq) && !errors.Is(got.err, workflow.ErrNotAwaiting) {
			t.Fatalf("workflow 输家错误应可判（ErrStaleSeq/ErrNotAwaiting）: %v", got.err)
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("workflow 并发决策必须单赢家: ok=%d err=%d", okCount, errCount)
	}
	wsnap, err := store.Load(ctx, runID)
	if err != nil {
		t.Fatalf("读 workflow 快照失败: %v", err)
	}
	if wsnap.Status != contract.StatusSucceeded {
		t.Fatalf("workflow 终态被输家覆盖了: %s", wsnap.Status)
	}

	// ── cluster 面 ──
	schema := testSchema(t, dsn)
	var applied atomic.Int64
	c1 := newApprovalCluster(t, dsn, schema, &applied)
	c2 := newApprovalCluster(t, dsn, schema, &applied)
	const sessionID = "pg-shared-race-approve"
	if err := c1.Submit(ctx, sessionID, "并发审批"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	cres, err := c1.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待挂起结果失败: %v", err)
	}
	if cres.Status != agentloop.StatusAwaitingApproval || cres.PendingCallID == "" {
		t.Fatalf("cluster 没有进入挂起态: %+v", cres)
	}
	type clOutcome struct {
		err error
	}
	cout := make(chan clOutcome, 2)
	for _, c := range []*cluster.Cluster{c1, c2} {
		c := c
		go func() {
			_, e := c.Approve(ctx, sessionID, cres.PendingCallID, true)
			cout <- clOutcome{err: e}
		}()
	}
	var cok, cerrCount int
	for i := 0; i < 2; i++ {
		got := <-cout
		if got.err == nil {
			cok++
			continue
		}
		cerrCount++
		if !errors.Is(got.err, taskboard.ErrTaken) && !errors.Is(got.err, taskboard.ErrTerminal) {
			t.Fatalf("cluster 输家错误应可判（ErrTaken/ErrTerminal）: %v", got.err)
		}
	}
	if cok != 1 || cerrCount != 1 {
		t.Fatalf("cluster 并发审批必须单赢家: ok=%d err=%d", cok, cerrCount)
	}
	if applied.Load() != 1 {
		t.Fatalf("cluster 并发审批的副作用应恰一次: %d", applied.Load())
	}
	if task := boardTask(t, c1, sessionID); task.State != taskboard.StateDone {
		t.Fatalf("cluster 最终任务状态不是 done: %+v", task)
	}
}
