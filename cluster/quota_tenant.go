// quota_tenant.go —— 租户维度的配额与公平消费（runtime#179）。
//
// # 它补的是哪一段
//
// 配额原语（kernel scheduling.QuotaStore）此前只有**单资源键**：
// Config.QuotaResource 一把键既当租户限流又当全局配额，单租户可以占满集群，
// 租户之间没有欠账排序。本文件把租户维度接进派发路径：
//
//   - **两级判据**：先全局池（QuotaResource）后租户池
//     （@@TenantQuotaResource@@ 形态的 `tenant:<id>:<resource>`，落在**同一个**
//     QuotaStore 上——kernel 判据单源，本包不另写限流器）；任一不足整单归还，
//     拒绝原因可判（全局不足 vs 租户不足是两个不同的处置方向）；
//   - **租户公平消费**（可选 TenantFair）：批量认领的候选序按租户欠账排
//     （kernel scheduling.FairPicker，权重同份、欠账本副本记账）——低频租户
//     在争抢下先被消费，不被饿死。
//
// # 边界
//
//   - 无租户声明的任务（Task.Tenant 空）走默认命名空间：不受租户限流、
//     不参与租户公平排序（既有单租户配额路径逐字不变）；
//   - 租户欠账是**副本本地**计数：跨副本公平要宿主持久化 Served
//     （kernel FairPicker.Served 快照语义），本包给的是单副本可判的公平序；
//   - pgstore 的租户**存储**作用域（tenant.ErrNoContext fail-closed）是另一
//     张面（pgstore/tenant.go）；本文件不复制那份判据。
package cluster

import (
	"context"
	"sort"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/concurrency/async"

	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"
)

// QuotaRejectReason 配额拒绝的可判原因（宿主按它分流：全局不足该扩容，
// 租户不足该调租户限额或等下一拍）。空串 = 未发生拒绝。
type QuotaRejectReason string

const (
	// QuotaRejectGlobal 全局池不足（QuotaResource 账本余额为零）。
	QuotaRejectGlobal QuotaRejectReason = "global_exhausted"
	// QuotaRejectTenant 租户池不足（该租户的并发预占已达声明上限）。
	QuotaRejectTenant QuotaRejectReason = "tenant_exhausted"
)

// Valid 拒绝原因是否在词表内（封闭词表，未知取值当天可判）。
func (r QuotaRejectReason) Valid() bool {
	switch r {
	case QuotaRejectGlobal, QuotaRejectTenant:
		return true
	}
	return false
}

// TenantQuotaResource 租户池的账本键：`tenant:<id>:<resource>`。
//
// 与全局池落在**同一个** QuotaStore 上（kernel 判据单源）；键形只是命名
// 约定——账目的隔离性由 QuotaStore 按 Resource 分账保证。
func TenantQuotaResource(tenant, resource string) string {
	return "tenant:" + tenant + ":" + resource
}

// orderTenantFair 批量候选的租户公平序：按租户欠账（served/weight 最小者
// 先出）稳定排序，同租户保持认领序。欠账计数是本副本的（见包级边界）。
//
// 不改变候选集本身——排序只决定消费顺序；认领已经发生（ClaimReady 返回
// 的租约在本副本名下），落选者照常当场归还。
func (env *execEnv) orderTenantFair(batch []taskboard.Task) []taskboard.Task {
	if !env.tenantFair || len(batch) < 2 {
		return batch
	}
	// 本批出现的租户（空租户 = 默认命名空间，不参与公平键——保持原相对序）。
	tenants := map[string]bool{}
	for _, t := range batch {
		if t.Tenant != "" {
			tenants[string(t.Tenant)] = true
		}
	}
	if len(tenants) < 2 {
		return batch
	}
	weights := make(map[string]int, len(tenants))
	for k := range tenants {
		weights[k] = 1 // 同份：租户之间不按权重偏袒
	}
	env.tenantMu.Lock()
	served := make(map[string]uint64, len(tenants))
	for k := range tenants {
		served[k] = env.tenantServed[k]
	}
	env.tenantMu.Unlock()
	picker, err := scheduling.NewFairPickerWithServed(weights, served)
	if err != nil {
		// 公平序装配失败不是拒绝执行的理由：保持原序（认领序）继续。
		return batch
	}
	// 欠账序：逐个 Pick 后 Record，得到本批的租户消费序列。
	// keys 先排序 ⇒ 平局按名字字典序 ⇒ 序列确定性从这里开始。
	keys := make([]string, 0, len(tenants))
	for k := range tenants {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// 消费优先序 = FairPicker 交错消费序列的**首现序**：逐拍模拟
	// Pick→Record（欠账推进），每个租户第一次被 Pick 到的位置就是它的
	// 消费优先级——欠账最深的租户先被服务（FairPicker 语义原样，
	// 不另写一份「谁欠最多」的排序判据）。每次 Pick 都 Record ⇒ 欠账
	// 单调推进 ⇒ 循环有界。
	order := make(map[string]int, len(keys))
	for assigned := 0; assigned < len(keys); {
		k := picker.Pick()
		if _, seen := order[k]; !seen {
			order[k] = assigned
			assigned++
		}
		picker.Record(k)
	}
	stableSortByTenantDebt(batch, order)
	return batch
}

// stableSortByTenantDebt 按租户欠账序稳定排序（空租户保持原相对序）。
func stableSortByTenantDebt(batch []taskboard.Task, order map[string]int) {
	sort.SliceStable(batch, func(i, j int) bool {
		ti, tj := string(batch[i].Tenant), string(batch[j].Tenant)
		oi, oj := order[ti], order[tj]
		if ti == "" || tj == "" {
			return false // 空租户不参与排序键：保持稳定
		}
		if oi == oj {
			return false // 同租户：保持认领序
		}
		return oi < oj
	})
}

// recordTenantServed 记一次租户消费（欠账推进；进程内互斥保护）。
func (env *execEnv) recordTenantServed(tenant string) {
	if tenant == "" {
		return
	}
	env.tenantMu.Lock()
	env.tenantServed[tenant]++
	env.tenantMu.Unlock()
}

// reserveQuotaTwoLevel 两级配额预占：先全局后租户，任一不足整单归还。
// 返回（释放函数、拒绝原因）；拒绝不是错误——错误只留给基础设施故障。
func (env *execEnv) reserveQuotaTwoLevel(ctx context.Context, task taskboard.Task) (func(), QuotaRejectReason, error) {
	if env.quota == nil {
		return nil, "", nil
	}
	global, err := env.quota.ReserveLease(ctx, scheduling.QuotaRequest{
		Resource: env.quotaResource,
		Amount:   env.quotaAmount,
		TaskID:   string(task.ID),
		Owner:    env.quotaOwner,
		TTL:      env.quotaTTL,
	})
	if err != nil {
		if errors.Is(err, scheduling.ErrQuotaExhausted) {
			return nil, QuotaRejectGlobal, nil
		}
		return nil, "", errors.Wrap(err, "cluster: 全局配额预占失败", "task", string(task.ID))
	}
	releaseGlobal := func() { releaseQuotaLease(ctx, env.quota, global) }

	// 租户池：无租户声明（默认命名空间）或该租户不受限（<=0）⇒ 只走全局。
	if env.tenantQuotaLimit == nil || task.Tenant == "" {
		return releaseGlobal, "", nil
	}
	if limit := env.tenantQuotaLimit(string(task.Tenant)); limit > 0 {
		tlease, err := env.quota.ReserveLease(ctx, scheduling.QuotaRequest{
			Resource: TenantQuotaResource(string(task.Tenant), env.quotaResource),
			Amount:   env.quotaAmount,
			TaskID:   string(task.ID),
			Owner:    env.quotaOwner,
			TTL:      env.quotaTTL,
		})
		if err != nil {
			releaseGlobal() // 任一不足/故障：整单归还（不超卖、不留半单）
			if errors.Is(err, scheduling.ErrQuotaExhausted) {
				return nil, QuotaRejectTenant, nil
			}
			return nil, "", errors.Wrap(err, "cluster: 租户配额预占失败",
				"task", string(task.ID), "tenant", string(task.Tenant))
		}
		return func() {
			releaseQuotaLease(ctx, env.quota, global)
			releaseQuotaLease(ctx, env.quota, tlease)
		}, "", nil
	}
	return releaseGlobal, "", nil
}

// releaseQuotaLease 收场释放（脱离父 ctx 的取消信号——收场必须完成；
// 判据单源 async.DetachedContext，与既有收场两步拼装同一口径）。
func releaseQuotaLease(ctx context.Context, q scheduling.QuotaStore, lease scheduling.QuotaLease) {
	_ = q.Release(async.DetachedContext(ctx), lease)
}
