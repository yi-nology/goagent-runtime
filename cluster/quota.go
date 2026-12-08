package cluster

import (
	"context"
	"time"

	"github.com/oekit/concurrency/loop"
	"github.com/yi-nology/goagent-kernel/scheduling"
)

// DefaultQuotaSweepInterval 配额回收扫描的缺省周期。
const DefaultQuotaSweepInterval = 30 * time.Second

// RunQuotaSweeper 周期调用 QuotaStore.SweepExpired，直到 ctx 取消。
//
// 回收判据在 QuotaStore 内部（到期 + 关联任务租约失效 + Oracle），本函数
// 委托 oekit/concurrency/loop 承接节拍：单轮 panic 自动收编（不打死回收循环）、
// 上轮完成后间隔 interval 再扫（IntervalAfterCompletion，慢扫描不重叠堆积）、
// ctx 取消后优雅排水。错误交给 onError（不静默吞）。
func RunQuotaSweeper(ctx context.Context, quota scheduling.QuotaStore, interval time.Duration, onError func(error)) {
	if quota == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultQuotaSweepInterval
	}
	loop.Run(ctx, loop.Config{
		Interval:     interval,
		FirstDelay:   interval,
		IntervalMode: loop.IntervalAfterCompletion,
		Name:         "cluster-quota-sweeper",
	}, func(runCtx context.Context) {
		if _, err := quota.SweepExpired(runCtx); err != nil && onError != nil {
			onError(err)
		}
	}).Wait()
}
