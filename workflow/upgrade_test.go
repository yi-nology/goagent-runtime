package workflow

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"
)

// 滚动升级兼容矩阵的内存形态用例（issue #177 §4 第 2、3 条）。
//
// 形态约定：旧代码与新代码是**两个 Engine 实例**（共享同一份快照存储），
// 版本身份由 Config.VersionID 显式给出。这样「代码升级」与「版本升级」两种
// 场景能被分别钉死：
//
//   - 代码升级（节点实现换了、图形状没变）⇒ 版本摘要不变 ⇒ 新代码可以接手
//     在跑实例（旧节点不重跑、旧产出逐字保留，新节点用新实现出结果）；
//   - 版本升级（宿主换了 VersionID）⇒ 版本身份不同 ⇒ 显式拒绝
//     （sop.ErrVersionMismatch），新代码不得作用到在跑实例。
//
// 门禁：docs/UPGRADE-MATRIX.md 的矩阵指针逐条指向本文件的用例，
// scripts/check-upgrade-matrix.sh 核指针真实存在（缺一即红）。

// upgradeGraph 造一条「准备 → 人工闸 → 收尾」的三节点图。
//
// 图形状对所有版本一致（版本摘要只看形状，不看闭包），节点实现由参数注入：
// 换实现 = 换代码；不换形状 = 不换版本身份。
func upgradeGraph(t *testing.T, prepare, finalize RunFunc) *Graph {
	t.Helper()
	return mustGraph(t,
		ScriptNode("prepare", prepare),
		GateNode("approve", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{"approved": Bool(true)}, nil
			},
		}, WithDependsOn("prepare")),
		ScriptNode("finalize", finalize, WithDependsOn("approve")),
	)
}

// upgradeStage 读节点产出的 stage 字段（升级用例的通用断言口）。
func upgradeStage(t *testing.T, res *Result, node string) string {
	t.Helper()
	v, ok := res.Output(node, "stage")
	if !ok {
		t.Fatalf("节点 %s 没有产出: %+v", node, res.Outputs)
	}
	s, err := v.AsString()
	if err != nil {
		t.Fatalf("节点 %s 的产出不是字符串: %v", node, err)
	}
	return s
}

// upgradeEvents 收集 workflow_* 事件（事件消费面：升级前后同一 run 的事件流）。
type upgradeEvents struct {
	mu    sync.Mutex
	types []string
	runs  []string
}

func (c *upgradeEvents) emitter() Emitter {
	return emitterFunc(func(_ context.Context, _ string, _ string, _ *uint64, typ, _ string, payload map[string]any) error {
		runID, _ := payload["run_id"].(string)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.types = append(c.types, typ)
		c.runs = append(c.runs, runID)
		return nil
	})
}

func (c *upgradeEvents) eventTypes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.types...)
}

func (c *upgradeEvents) runIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.runs...)
}

// upgradeHasType 报告事件类型表里有没有某一类。
func upgradeHasType(types []string, want string) bool {
	for _, typ := range types {
		if typ == want {
			return true
		}
	}
	return false
}

// TestUpgradeSameVersionNewCodeTakesOver 旧版本写入快照与事件 → 新代码接手：
// 同版本身份下新代码恢复挂起中的运行，已完成节点不重跑、旧产出逐字保留，
// 新节点用新实现出结果（对应升级矩阵 UM-01）。
func TestUpgradeSameVersionNewCodeTakesOver(t *testing.T) {
	store := newMemStore(t)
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
	oldEvents := &upgradeEvents{}
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1", Emitter: oldEvents.emitter()}, oldGraph)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEvents := &upgradeEvents{}
	newEng, err := New(Config{Store: store, VersionID: "wf-v1", Emitter: newEvents.emitter()}, newGraph)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	// 代码升级不动版本身份：定义 / 版本 / 摘要全等（摘要只看图形状）。
	oldRef, newRef := oldEng.VersionRef(), newEng.VersionRef()
	if oldRef.Definition != newRef.Definition || oldRef.Version != newRef.Version ||
		oldRef.Digest != newRef.Digest {
		t.Fatalf("同版本的版本身份不一致: old=%+v new=%+v", oldRef, newRef)
	}

	ctx := context.Background()
	res, err := oldEng.Run(ctx, "upgrade-takeover", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken
	// 旧版本已把快照（版本身份 + 已完成节点的产出）落库。
	snap, err := store.Load(ctx, "upgrade-takeover")
	if err != nil {
		t.Fatalf("读旧版本快照失败: %v", err)
	}
	if snap.Fields["version_id"] != "wf-v1" || snap.Fields["definition_id"] == "" {
		t.Fatalf("旧快照没有绑定版本身份: %+v", snap.Fields)
	}

	// 新代码接手：按原版本身份恢复挂起中的运行。
	res2, err := newEng.Resume(ctx, "upgrade-takeover", token, true, nil)
	if err != nil || res2.Status != contract.StatusSucceeded {
		t.Fatalf("新代码接手失败: res=%+v err=%v", res2, err)
	}
	if prepareCalls.Load() != 1 {
		t.Fatalf("已完成节点被新代码重跑: prepare=%d", prepareCalls.Load())
	}
	if finalizeCalls.Load() != 1 {
		t.Fatalf("收尾节点没有执行一次: finalize=%d", finalizeCalls.Load())
	}
	// 旧节点的产出逐字保留（没被新实现覆盖），新节点用新实现出结果。
	if got := upgradeStage(t, res2, "prepare"); got != "old" {
		t.Fatalf("旧节点的产出没有保留: %q", got)
	}
	if got := upgradeStage(t, res2, "finalize"); got != "new-final" {
		t.Fatalf("新代码没有生效: %q", got)
	}
	// 升级不换版本 ⇒ 快照仍绑定同一版本身份。
	snap2, err := store.Load(ctx, "upgrade-takeover")
	if err != nil {
		t.Fatalf("读接手后的快照失败: %v", err)
	}
	if snap2.Fields["version_id"] != "wf-v1" {
		t.Fatalf("接手后版本身份被改了: %q", snap2.Fields["version_id"])
	}

	// 事件消费面：升级前后的事件流同属一个 run，类型都在 workflow_* 词表内。
	types := append(oldEvents.eventTypes(), newEvents.eventTypes()...)
	for _, typ := range types {
		if !strings.HasPrefix(typ, "workflow_") {
			t.Fatalf("事件类型不在 workflow_* 词表内: %q", typ)
		}
	}
	if !upgradeHasType(oldEvents.eventTypes(), EventGatePending) {
		t.Fatalf("旧版本没有出挂起事件: %+v", oldEvents.eventTypes())
	}
	if !upgradeHasType(newEvents.eventTypes(), EventRunFinished) {
		t.Fatalf("新版本没有出收口事件: %+v", newEvents.eventTypes())
	}
	for _, runID := range append(oldEvents.runIDs(), newEvents.runIDs()...) {
		if runID != "upgrade-takeover" {
			t.Fatalf("事件里的 run 身份漂移: %q", runID)
		}
	}
}

// TestUpgradeVersionIdentityChangeRejectsOldRun 版本身份升级（宿主换
// VersionID）：新版本执行器对在跑实例显式拒绝，新实例走新版本（对应矩阵
// UM-02）。
func TestUpgradeVersionIdentityChangeRejectsOldRun(t *testing.T) {
	store := newMemStore(t)
	g := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1")}, nil
		},
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1-final")}, nil
		},
	)
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1"}, g)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEng, err := New(Config{Store: store, VersionID: "wf-v2"}, g)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	ctx := context.Background()
	res, err := oldEng.Run(ctx, "upgrade-version", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	// 新版本不得作用到在跑实例：Run 与 Resume 都被显式拒绝。
	if _, err := newEng.Run(ctx, "upgrade-version", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("新版本续跑在跑实例应被拒: %v", err)
	}
	if _, err := newEng.Resume(ctx, "upgrade-version", token, true, nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("新版本接手挂起中的实例应被拒: %v", err)
	}
	// 拒绝后旧实例未被新版本动过（仍挂起、令牌不变、版本仍是 v1）。
	snap, err := store.Load(ctx, "upgrade-version")
	if err != nil {
		t.Fatalf("读旧实例快照失败: %v", err)
	}
	if snap.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧实例被新版本推进了: %s", snap.Status)
	}
	if snap.Fields["pending_token"] != token {
		t.Fatalf("旧实例的挂起令牌被换了: %q", snap.Fields["pending_token"])
	}
	if snap.Fields["version_id"] != "wf-v1" {
		t.Fatalf("旧实例的版本身份被改了: %q", snap.Fields["version_id"])
	}

	// 新版本新开 Run 正常，且绑定新版本身份（与旧实例互不串）。
	res2, err := newEng.Run(ctx, "upgrade-version-new", nil)
	if err != nil || res2.Status != contract.StatusWaitingApproval {
		t.Fatalf("新版本新开 Run 失败: res=%+v err=%v", res2, err)
	}
	snapNew, err := store.Load(ctx, "upgrade-version-new")
	if err != nil {
		t.Fatalf("读新实例快照失败: %v", err)
	}
	if snapNew.Fields["version_id"] != "wf-v2" {
		t.Fatalf("新实例没有绑定新版本身份: %q", snapNew.Fields["version_id"])
	}
}

// TestUpgradePendingGateOldVersionResumesOldRun 挂起中换版：旧版本实例按原
// 版本恢复，新版本实例不得作用到它，新实例走新版本、两者互不串（对应矩阵
// UM-04）。
func TestUpgradePendingGateOldVersionResumesOldRun(t *testing.T) {
	store := newMemStore(t)
	g := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1")}, nil
		},
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1-final")}, nil
		},
	)
	oldEvents := &upgradeEvents{}
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1", Emitter: oldEvents.emitter()}, g)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEvents := &upgradeEvents{}
	newEng, err := New(Config{Store: store, VersionID: "wf-v2", Emitter: newEvents.emitter()}, g)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	ctx := context.Background()
	res, err := oldEng.Run(ctx, "upgrade-pending", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	// 换版后：新版本不得作用到旧实例。
	if _, err := newEng.Resume(ctx, "upgrade-pending", token, true, nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("新版本接手挂起中的实例应被拒: %v", err)
	}
	// 旧实例仍是挂起态（没被新版本推进）。
	snap, err := store.Load(ctx, "upgrade-pending")
	if err != nil {
		t.Fatalf("读旧实例快照失败: %v", err)
	}
	if snap.Status != contract.StatusWaitingApproval || snap.Fields["pending_token"] != token {
		t.Fatalf("旧实例被新版本推进了: status=%s token=%q",
			snap.Status, snap.Fields["pending_token"])
	}

	// 按原版本恢复：旧版本执行器续跑成功。
	res2, err := oldEng.Resume(ctx, "upgrade-pending", token, true, nil)
	if err != nil || res2.Status != contract.StatusSucceeded {
		t.Fatalf("按原版本恢复失败: res=%+v err=%v", res2, err)
	}
	if got := upgradeStage(t, res2, "finalize"); got != "v1-final" {
		t.Fatalf("恢复后走的不是原版本的实现: %q", got)
	}

	// 新实例走新版本：两个实例的版本绑定互不串。
	res3, err := newEng.Run(ctx, "upgrade-pending-new", nil)
	if err != nil || res3.Status != contract.StatusWaitingApproval {
		t.Fatalf("新版本新开 Run 失败: res=%+v err=%v", res3, err)
	}
	snapOld, err := store.Load(ctx, "upgrade-pending")
	if err != nil {
		t.Fatal(err)
	}
	snapNew, err := store.Load(ctx, "upgrade-pending-new")
	if err != nil {
		t.Fatal(err)
	}
	if snapOld.Fields["version_id"] != "wf-v1" {
		t.Fatalf("旧实例的版本身份被改了: %q", snapOld.Fields["version_id"])
	}
	if snapNew.Fields["version_id"] != "wf-v2" {
		t.Fatalf("新实例没有绑定新版本身份: %q", snapNew.Fields["version_id"])
	}

	// 事件消费面：旧实例的事件流自始至终只带旧 run 的身份（挂起 → 恢复 →
	// 收口），新版本只碰新实例 —— 换版不串事件。
	if !upgradeHasType(oldEvents.eventTypes(), EventGatePending) {
		t.Fatalf("旧版本没有出挂起事件: %+v", oldEvents.eventTypes())
	}
	if !upgradeHasType(oldEvents.eventTypes(), EventRunFinished) {
		t.Fatalf("旧版本恢复后没有出收口事件: %+v", oldEvents.eventTypes())
	}
	for _, runID := range oldEvents.runIDs() {
		if runID != "upgrade-pending" {
			t.Fatalf("旧实例的事件身份漂移: %q", runID)
		}
	}
	for _, runID := range newEvents.runIDs() {
		if runID != "upgrade-pending-new" {
			t.Fatalf("新版本的事件串到了旧实例: %q", runID)
		}
	}
}

// TestUpgradePendingGateReturnToRejectedByNewVersion 挂起中换版的退回决策：
// 新版本不得作用到旧实例的退回；按原版本退回则目标节点重跑、令牌换新
// （对应矩阵 UM-04 的 ReturnTo 列）。
func TestUpgradePendingGateReturnToRejectedByNewVersion(t *testing.T) {
	store := newMemStore(t)
	var prepareCalls atomic.Int32
	g := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			prepareCalls.Add(1)
			return Values{"stage": String("v1")}, nil
		},
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1-final")}, nil
		},
	)
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1"}, g)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEng, err := New(Config{Store: store, VersionID: "wf-v2"}, g)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	ctx := context.Background()
	res, err := oldEng.Run(ctx, "upgrade-return", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	// 换版后：新版本不得作用到旧实例的退回决策。
	if _, err := newEng.ReturnTo(ctx, "upgrade-return", token, "prepare", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("新版本对旧实例落退回应被拒: %v", err)
	}
	// 按原版本退回：目标节点重跑、再次挂起、令牌换新。
	res2, err := oldEng.ReturnTo(ctx, "upgrade-return", token, "prepare", []byte("方案要重写"))
	if err != nil {
		t.Fatalf("按原版本退回失败: %v", err)
	}
	if res2.Status != contract.StatusWaitingApproval {
		t.Fatalf("退回后应再次挂起: %s", res2.Status)
	}
	if prepareCalls.Load() != 2 {
		t.Fatalf("退回目标节点应重跑: prepare=%d", prepareCalls.Load())
	}
	if res2.PendingToken == token {
		t.Fatalf("退回后令牌必须换新")
	}
}

// TestUpgradeSameVersionContentChangeRejectsOldRun 同名版本内容变化
// （VersionID 未换、图形状变了）：版本摘要不符 ⇒ 在跑实例被显式拒绝，
// Run / Resume / ReturnTo 三条路径同判据（对应矩阵 UM-03）。
func TestUpgradeSameVersionContentChangeRejectsOldRun(t *testing.T) {
	store := newMemStore(t)
	oldGraph := upgradeGraph(t,
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1")}, nil
		},
		func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1-final")}, nil
		},
	)
	// 同名版本、图形状变了（多一个节点）⇒ 版本摘要随之变化。
	newGraph := mustGraph(t,
		ScriptNode("prepare", func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1")}, nil
		}),
		GateNode("approve", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{"approved": Bool(true)}, nil
			},
		}, WithDependsOn("prepare")),
		ScriptNode("finalize", func(context.Context, Input) (Values, error) {
			return Values{"stage": String("v1-final")}, nil
		}, WithDependsOn("approve")),
		ScriptNode("extra", func(context.Context, Input) (Values, error) {
			return Values{"stage": String("extra")}, nil
		}, WithDependsOn("finalize")),
	)
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1"}, oldGraph)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	newEng, err := New(Config{Store: store, VersionID: "wf-v1"}, newGraph)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	ctx := context.Background()
	res, err := oldEng.Run(ctx, "upgrade-content", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("旧版本应挂起等审批: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	// 三条路径同判据：版本摘要不符 ⇒ 显式拒绝。
	if _, err := newEng.Run(ctx, "upgrade-content", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("同名版本内容变化后续跑应被拒: %v", err)
	}
	if _, err := newEng.Resume(ctx, "upgrade-content", token, true, nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("同名版本内容变化后恢复应被拒: %v", err)
	}
	if _, err := newEng.ReturnTo(ctx, "upgrade-content", token, "prepare", nil); !errors.Is(err, sop.ErrVersionMismatch) {
		t.Fatalf("同名版本内容变化后退回应被拒: %v", err)
	}
	// 旧实例未被推进（仍在挂起态、版本身份没变）。
	snap, err := store.Load(ctx, "upgrade-content")
	if err != nil {
		t.Fatalf("读旧实例快照失败: %v", err)
	}
	if snap.Status != contract.StatusWaitingApproval || snap.Fields["pending_token"] != token {
		t.Fatalf("旧实例被推进了: status=%s token=%q",
			snap.Status, snap.Fields["pending_token"])
	}
	if snap.Fields["version_id"] != "wf-v1" {
		t.Fatalf("旧实例的版本身份被改了: %q", snap.Fields["version_id"])
	}
}

// TestUpgradeNewCodeResumesInterruptedRun 进程重启 / 换代码续跑：旧版本留下
// 一份「跑到一半」的快照（status=running、已完成节点在 Done 里），新代码
// 按原版本身份 Run 同一个实例 ⇒ 已完成节点不重跑、旧产出逐字保留、新节点
// 用新实现出结果（对应矩阵 UM-01 的 Run 列）。
func TestUpgradeNewCodeResumesInterruptedRun(t *testing.T) {
	store := newMemStore(t)
	var prepareCalls, finalizeCalls atomic.Int32
	oldGraph := mustGraph(t,
		ScriptNode("prepare", func(context.Context, Input) (Values, error) {
			prepareCalls.Add(1)
			return Values{"stage": String("old")}, nil
		}),
		ScriptNode("finalize", func(context.Context, Input) (Values, error) {
			finalizeCalls.Add(1)
			return Values{"stage": String("old-final")}, nil
		}, WithDependsOn("prepare")),
	)
	newGraph := mustGraph(t,
		ScriptNode("prepare", func(context.Context, Input) (Values, error) {
			prepareCalls.Add(1)
			return Values{"stage": String("new")}, nil
		}),
		ScriptNode("finalize", func(context.Context, Input) (Values, error) {
			finalizeCalls.Add(1)
			return Values{"stage": String("new-final")}, nil
		}, WithDependsOn("prepare")),
	)
	oldEng, err := New(Config{Store: store, VersionID: "wf-v1"}, oldGraph)
	if err != nil {
		t.Fatalf("装配旧版本执行器失败: %v", err)
	}
	// 旧版本留下的半截快照：跑了一半、绑定了版本身份。
	// 产出用仓内自己的序列化形态（快照字段值形态由本包定义）。
	rawPrepare, merr := marshalValues(Values{"stage": String("old")})
	if merr != nil {
		t.Fatalf("序列化旧产出失败: %v", merr)
	}
	if err := store.SaveIfNewer(context.Background(), checkpoint.Snapshot{
		RunID:  "upgrade-interrupted",
		Seq:    1,
		Status: contract.StatusRunning,
		Done:   []string{"prepare"},
		Fields: map[string]string{
			"definition_id":  string(oldEng.VersionRef().Definition),
			"version_id":     string(oldEng.VersionRef().Version),
			"version_digest": oldEng.VersionRef().Digest,
			"output.prepare": string(rawPrepare),
		},
	}); err != nil {
		t.Fatalf("造半截快照失败: %v", err)
	}

	newEng, err := New(Config{Store: store, VersionID: "wf-v1"}, newGraph)
	if err != nil {
		t.Fatalf("装配新版本执行器失败: %v", err)
	}
	res, err := newEng.Run(context.Background(), "upgrade-interrupted", nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("新代码续跑半截实例失败: res=%+v err=%v", res, err)
	}
	if prepareCalls.Load() != 0 {
		t.Fatalf("已完成节点被新代码重跑: prepare=%d", prepareCalls.Load())
	}
	if finalizeCalls.Load() != 1 {
		t.Fatalf("剩余节点没有执行一次: finalize=%d", finalizeCalls.Load())
	}
	if got := upgradeStage(t, res, "prepare"); got != "old" {
		t.Fatalf("旧节点的产出没有保留: %q", got)
	}
	if got := upgradeStage(t, res, "finalize"); got != "new-final" {
		t.Fatalf("新代码没有生效: %q", got)
	}
}
