package workflow

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"

	"github.com/yi-nology/goagent-runtime/pgstore"
)

// 真 PG 形态的滚动升级用例（issue #177 §4 第 2 条的 PG 侧，对应矩阵 UM-06）。
//
// 形态：旧版本把快照与事件写进 PostgreSQL（Joint 面：同事务落库）→ 新代码
// 接手（Resume / 审批 / 续跑）→ 断言与内存形态一致：
//
//   - 旧版本写入的快照带版本身份，经 PG 往返逐字保留；
//   - 版本身份不同的新执行器对在跑实例显式拒绝（sop.ErrVersionMismatch）；
//   - 同版本身份的新代码接手成功：已完成节点不重跑、旧产出保留、新节点
//     用新实现出结果。
//
// 没有 GAK_PGREF_DSN 时显式 skip（写明起法），不伪造结果。
func TestPGUpgradeOldVersionSnapshotTakenOverByNewCode(t *testing.T) {
	pool := pgPool(t)
	store := pgstore.NewStore(pool)
	ctx := context.Background()

	var prepareCalls, finalizeCalls atomic.Int32
	oldGraph := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			prepareCalls.Add(1)
			return Values{"stage": String("old")}, nil
		},
		func(context.Context, Input) (Values, error) {
			finalizeCalls.Add(1)
			return Values{"stage": String("old-final")}, nil
		},
	)
	newGraph := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			prepareCalls.Add(1)
			return Values{"stage": String("new")}, nil
		},
		func(context.Context, Input) (Values, error) {
			finalizeCalls.Add(1)
			return Values{"stage": String("new-final")}, nil
		},
	)
	oldEng, err := New(Config{
		Store: store.Snapshots(), Joint: store, VersionID: "wf-v1",
	}, oldGraph)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEng, err := New(Config{
		Store: store.Snapshots(), Joint: store, VersionID: "wf-v1",
	}, newGraph)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	otherEng, err := New(Config{
		Store: store.Snapshots(), Joint: store, VersionID: "wf-v2",
	}, newGraph)
	if err != nil {
		t.Fatalf("装配另一版本执行器失败: %v", err)
	}

	// 旧版本写入快照与事件（挂起等审批）。
	res, err := oldEng.Run(ctx, "pg-upgrade-1", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken
	snap, err := store.Snapshots().Load(ctx, "pg-upgrade-1")
	if err != nil {
		t.Fatalf("读 PG 快照失败: %v", err)
	}
	if snap.Fields["version_id"] != "wf-v1" || snap.Fields["definition_id"] == "" {
		t.Fatalf("PG 快照没有绑定版本身份: %+v", snap.Fields)
	}
	if snap.Fields["pending_token"] != token {
		t.Fatalf("PG 快照的挂起令牌漂移: %q", snap.Fields["pending_token"])
	}
	// 事件与快照同事务落库：旧版本的挂起事件在 PG 里读得到。
	events, err := store.Events().ListAfter(ctx, 0, 100)
	if err != nil {
		t.Fatalf("读 PG 事件失败: %v", err)
	}
	var pendingSeen bool
	for _, ev := range events {
		if ev.Type == EventGatePending && ev.SessionID == "pg-upgrade-1" {
			pendingSeen = true
		}
	}
	if !pendingSeen {
		t.Fatalf("PG 里没有旧版本的挂起事件: %+v", events)
	}

	// 版本身份不同的执行器对在跑实例显式拒绝。
	if _, err := otherEng.Resume(ctx, "pg-upgrade-1", token, true, nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("另一版本接手 PG 里的在跑实例应被拒: %v", err)
	}

	// 同版本身份的新代码接手：旧节点不重跑、旧产出保留、新节点用新实现。
	res2, err := newEng.Resume(ctx, "pg-upgrade-1", token, true, nil)
	if err != nil || res2.Status != contract.StatusSucceeded {
		t.Fatalf("新代码接手失败: res=%+v err=%v", res2, err)
	}
	if prepareCalls.Load() != 1 {
		t.Fatalf("已完成节点被新代码重跑: prepare=%d", prepareCalls.Load())
	}
	if finalizeCalls.Load() != 1 {
		t.Fatalf("收尾节点没有执行一次: finalize=%d", finalizeCalls.Load())
	}
	if got := upgradeStage(t, res2, "prepare"); got != "old" {
		t.Fatalf("旧节点的产出没有保留: %q", got)
	}
	if got := upgradeStage(t, res2, "finalize"); got != "new-final" {
		t.Fatalf("新代码没有生效: %q", got)
	}
	// PG 往返后版本身份不变（升级不换版本 ⇒ 版本字段不变）。
	snap2, err := store.Snapshots().Load(ctx, "pg-upgrade-1")
	if err != nil {
		t.Fatalf("读接手后的 PG 快照失败: %v", err)
	}
	if snap2.Fields["version_id"] != "wf-v1" {
		t.Fatalf("接手后版本身份被改了: %q", snap2.Fields["version_id"])
	}
	if snap2.Status != contract.StatusSucceeded {
		t.Fatalf("接手后终态不对: %s", snap2.Status)
	}
}
