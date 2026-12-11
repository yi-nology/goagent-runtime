// wallclock_test.go —— 墙钟预算 watcher 单源的判据（runtime#218）。
//
// 判据是**竞态序**：cancel 与 kill/close 的先后在六处手写 watcher 里各有一份
// （dockersession.go 的实录：cancel 与 close 的竞态会误判成传输故障）。收成
// 单源后，这一处易错面必须逐字保住——本文件把两种真实存在的序各钉一条。
package containerbackend

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestWallClockFireCancelBeforeAction 到点动作里「先取消再动作」：动作执行时
// cause 已是 errWallClock（读侧醒来即见已定案的判据）。
func TestWallClockFireCancelBeforeAction(t *testing.T) {
	var (
		mu         sync.Mutex
		fired      bool
		causeAtAct error
	)
	var ctx context.Context
	var stop func()
	ctx, stop = startWallClock(context.Background(), 20*time.Millisecond, "containerbackend.test_wallclock",
		wallclockActions{
			Fire: func(runCtx context.Context, cancel context.CancelCauseFunc) {
				cancel(errWallClock)
				mu.Lock()
				causeAtAct = context.Cause(runCtx)
				fired = true
				mu.Unlock()
			},
		})
	defer stop()

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("墙钟到点应取消 ctx（watcher 未触发）")
	}
	// 等动作收尾（动作在 cancel 之后继续跑）。
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		done := fired
		mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("到点动作未执行")
		}
		time.Sleep(time.Millisecond)
	}
	mu.Lock()
	cause := causeAtAct
	mu.Unlock()
	if !errors.Is(cause, errWallClock) {
		t.Fatalf("「先取消再动作」的序：动作时 cause 应已是 errWallClock: got=%v", cause)
	}
	if !errors.Is(context.Cause(ctx), errWallClock) {
		t.Fatalf("ctx cause 应为 errWallClock: got=%v", context.Cause(ctx))
	}
}

// TestWallClockFireActionBeforeCancel 到点动作里「先动作再取消」：动作执行时
// cause 尚未定案（容器已 SIGKILL 之后才把墙钟判据定案——docker 路径的序）。
func TestWallClockFireActionBeforeCancel(t *testing.T) {
	var (
		mu             sync.Mutex
		fired          bool
		causeBeforeAct error
	)
	var ctx context.Context
	var stop func()
	ctx, stop = startWallClock(context.Background(), 20*time.Millisecond, "containerbackend.test_wallclock",
		wallclockActions{
			Fire: func(runCtx context.Context, cancel context.CancelCauseFunc) {
				mu.Lock()
				causeBeforeAct = context.Cause(runCtx)
				fired = true
				mu.Unlock()
				cancel(errWallClock)
			},
		})
	defer stop()

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("墙钟到点应取消 ctx（watcher 未触发）")
	}
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		done := fired
		mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("到点动作未执行")
		}
		time.Sleep(time.Millisecond)
	}
	mu.Lock()
	cause := causeBeforeAct
	mu.Unlock()
	if cause != nil {
		t.Fatalf("「先动作再取消」的序：动作时 cause 应尚未定案: got=%v", cause)
	}
}

// TestWallClockNoDeadlineNoTimer 没有墙钟就没有定时器（只听取消）：到点动作
// 不该发生；父 ctx 取消时取消动作发生。
func TestWallClockNoDeadlineNoTimer(t *testing.T) {
	var (
		mu       sync.Mutex
		canceled bool
		fired    bool
	)
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	var ctx context.Context
	var stop func()
	ctx, stop = startWallClock(parent, 0, "containerbackend.test_wallclock",
		wallclockActions{
			Fire:   func(context.Context, context.CancelCauseFunc) { mu.Lock(); fired = true; mu.Unlock() },
			Cancel: func(context.Context) { mu.Lock(); canceled = true; mu.Unlock() },
		})
	defer stop()

	// 没有墙钟 ⇒ 不该有到点动作。
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	gotFire := fired
	gotCancel := canceled
	mu.Unlock()
	if gotFire {
		t.Fatal("没有墙钟就不该有到点动作")
	}
	if gotCancel {
		t.Fatal("父 ctx 未取消就不该有取消动作")
	}
	// 父 ctx 取消 ⇒ 取消动作发生（把取消传到流/连接，让读侧醒）。
	cancelParent()
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		gotCancel = canceled
		mu.Unlock()
		if gotCancel {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("父 ctx 取消后取消动作未发生")
		}
		time.Sleep(time.Millisecond)
	}
	if ctx.Err() == nil {
		t.Fatal("父 ctx 取消后派生 ctx 应随之取消")
	}
}

// TestWallClockStopEndsWatcher 收口：stop() 之后 watcher 停下——长墙钟也不该
// 在收口后继续到点动作（不留野 goroutine）。
func TestWallClockStopEndsWatcher(t *testing.T) {
	var (
		mu    sync.Mutex
		fired bool
	)
	_, stop := startWallClock(context.Background(), 5*time.Second, "containerbackend.test_wallclock",
		wallclockActions{
			Fire: func(context.Context, context.CancelCauseFunc) { mu.Lock(); fired = true; mu.Unlock() },
		})
	stop()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	got := fired
	mu.Unlock()
	if got {
		t.Fatal("收口后 watcher 不该再触发到点动作")
	}
}
