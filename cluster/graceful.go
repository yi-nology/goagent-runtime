package cluster

// graceful.go —— 优雅收尾排空收敛的单源循环（#656 三节 H）。
//
// Cluster.CloseGraceful 与 RemoteExecutor.CloseGraceful 曾各带一份逐字同形的
// 收敛段：关排空信号后等在途自然收场，ctx 预算耗尽回落取消语义（在途封口，
// 任务留待接管）。本助手把这段收敛循环收成一份——kernel/drain 的 Drain 形态
// 不适配这里的错误传播语义（无返回值、需 Active 计数器），已作为观察项回评
// kernel #656；若上游补「返回 error 的会话级变体」再消费，届时本助手改为委托。
//
// 语义（与原两份逐字一致）：
//   - 排空信号由调用方先关（close(drainCh)），本函数只负责「等 + 回落」；
//   - 在途自然收敛：label 打点的 GoSafe 里等 wg 归零；
//   - ctx 预算耗尽：调 onTimeout（取消在途——与 Close 同路径），并继续等
//     在途收场（取消只是触发收场，不等于收场完成）；
//   - 返回回落错误（nil = 自然排空）。

import (
	"context"
	"sync"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"
)

func awaitGracefulDrain(ctx context.Context, label, subject string, wg *sync.WaitGroup, onTimeout func()) error {
	drained := make(chan struct{})
	async.GoSafeLabeled(label, func() {
		wg.Wait()
		close(drained)
	})
	var drainErr error
	select {
	case <-drained:
	case <-ctx.Done():
		// 超时回落取消语义：在途封口（与 Close 同路径），任务留待接管。
		drainErr = errors.Wrap(ctx.Err(), subject+": 优雅收尾超时，已回落取消语义（在途封口，任务待接管）")
		if onTimeout != nil {
			onTimeout()
		}
		<-drained
	}
	return drainErr
}
