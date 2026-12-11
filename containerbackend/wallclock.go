// wallclock.go —— 墙钟预算 watcher 的包内单源（runtime#218）。
//
// # 它收的是哪一段
//
// 墙钟预算的**判据**（到点即收、cause 传递、预算用尽不是引擎故障）归 kernel；
// 本包只收**竞态序**——「cancel 与 kill/close 的先后」这一处易错面：六处
// 手写 watcher 各自维护一份（dockersession.go 的实录：cancel 与 close 的
// 竞态会误判成传输故障）。六份复制体 ⇒ 六处各自漂移。
//
// # 形态
//
//   - WithCancelCause 派生 runCtx（cause = errWallClock ⇒ 预算到点可判）；
//   - GoSafeLabeled 起 watcher goroutine（带任务归属标签）；
//   - deadline > 0 才设定时器（没有墙钟就没有定时器——只听取消）；
//   - 到点执行 Fire（拿到 cancel 以自行决定竞态序）；调用方取消时执行
//     Cancel（把取消传到流/连接，让读侧醒）；
//   - stop 收口：取消并等 watcher 停下（不留野 goroutine、不漏 timer）。
package containerbackend

import (
	"context"
	"time"

	"github.com/oekit/concurrency/async"
)

// wallclockActions 墙钟 watcher 的两处动作。
//
// 动作**拿到派生 ctx 与 cancel**，不靠闭包捕获外层变量——watcher goroutine
// 与调用方并发跑，捕获「调用方随后还会改的变量」= 数据竞态（实测踩过）。
type wallclockActions struct {
	// Fire 到点动作：拿到 runCtx 与 cancel 以自行决定竞态序（先取消再关流 /
	// 先杀再取消 两种序都真实存在，见各调用点注释）。nil = 只取消、不定案动作。
	Fire func(runCtx context.Context, cancel context.CancelCauseFunc)
	// Cancel 调用方取消时的动作（把取消传到流/连接，让读侧醒）。nil = 无动作。
	Cancel func(runCtx context.Context)
}

// startWallClock 起墙钟预算 watcher。
//
// 返回 (runCtx, stop)：runCtx 是带取消原因的派生 ctx（cause = errWallClock）；
// stop 是收口函数，**必须 defer 调用**——它取消并等 watcher 停下。
//
// deadline <= 0 ⇒ 不设定时器（只听取消）——「没有墙钟就没有定时器」的原语义。
func startWallClock(parent context.Context, deadline time.Duration, task string,
	actions wallclockActions) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(parent)
	done := make(chan struct{})
	async.GoSafeLabeled(task, func() {
		defer close(done)
		var timer *time.Timer
		var tick <-chan time.Time
		if deadline > 0 {
			timer = time.NewTimer(deadline)
			defer timer.Stop()
			tick = timer.C
		}
		select {
		case <-tick:
			if actions.Fire != nil {
				actions.Fire(ctx, cancel)
			}
			cancel(errWallClock)
		case <-ctx.Done():
			if actions.Cancel != nil {
				actions.Cancel(ctx)
			}
		}
	})
	return ctx, func() {
		cancel(errWallClock)
		<-done
	}
}
