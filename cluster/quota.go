package cluster

import (
	"context"
	"time"

	"github.com/yi-nology/goagent-kernel/scheduling"
)

// DefaultQuotaSweepInterval 配额回收扫描的缺省周期。
const DefaultQuotaSweepInterval = 30 * time.Second

// RunQuotaSweeper 周期调用 QuotaStore.SweepExpired，直到 ctx 取消。
//
// 回收判据在 QuotaStore 内部（到期 + 关联任务租约失效 + Oracle），本函数
// 只负责节拍：错误交给 onError（不静默吞、也不让一次失败停掉后续扫描）。
// 宿主可自行用 async.GoSafe 包它；Cluster/Remote 的 Start 已内置（Quota
// 非 nil 时）。
func RunQuotaSweeper(ctx context.Context, quota scheduling.QuotaStore, interval time.Duration, onError func(error)) {
	if quota == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultQuotaSweepInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := quota.SweepExpired(ctx); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}
