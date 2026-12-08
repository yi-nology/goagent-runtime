package cluster_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/scheduling"

	"github.com/yi-nology/goagent-runtime/cluster"
)

// sweepQuota 只关心 SweepExpired 的配额替身（其余方法不参与本用例）。
type sweepQuota struct {
	sweeps    atomic.Int64
	fail      atomic.Bool
	panicOnce atomic.Bool
}

func (q *sweepQuota) Reserve(context.Context, string, int64) (scheduling.QuotaLease, error) {
	return scheduling.QuotaLease{}, nil
}

func (q *sweepQuota) ReserveLease(context.Context, scheduling.QuotaRequest) (scheduling.QuotaLease, error) {
	return scheduling.QuotaLease{}, nil
}

func (q *sweepQuota) Release(context.Context, scheduling.QuotaLease) error { return nil }
func (q *sweepQuota) Reclaim(context.Context, scheduling.QuotaLease) error { return nil }

func (q *sweepQuota) SweepExpired(context.Context) (int, error) {
	n := q.sweeps.Add(1)
	if n == 1 && q.panicOnce.Load() {
		panic("boom: transient quota store panic")
	}
	if q.fail.Load() {
		return 0, scheduling.ErrNoLeaseOracle
	}
	return 0, nil
}

func TestRunQuotaSweeperCallsAndStops(t *testing.T) {
	q := &sweepQuota{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		cluster.RunQuotaSweeper(ctx, q, 10*time.Millisecond, func(error) {})
	}()
	deadline := time.Now().Add(time.Second)
	for q.sweeps.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if q.sweeps.Load() < 2 {
		t.Fatalf("SweepExpired 调用次数 = %d，want >=2", q.sweeps.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ctx 取消后扫描循环未退出")
	}
}

func TestRunQuotaSweeperReportsErrorsAndContinues(t *testing.T) {
	q := &sweepQuota{}
	q.fail.Store(true)
	var errs atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		cluster.RunQuotaSweeper(ctx, q, 10*time.Millisecond, func(error) { errs.Add(1) })
	}()
	deadline := time.Now().Add(time.Second)
	for errs.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if errs.Load() < 2 || q.sweeps.Load() < 2 {
		t.Fatalf("错误回调/继续扫描不成立: errs=%d sweeps=%d", errs.Load(), q.sweeps.Load())
	}
}

func TestRunQuotaSweeperNilIsNoop(t *testing.T) {
	cluster.RunQuotaSweeper(context.Background(), nil, time.Millisecond, nil)
}

func TestRunQuotaSweeperSurvivesPanic(t *testing.T) {
	q := &sweepQuota{}
	q.panicOnce.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		cluster.RunQuotaSweeper(ctx, q, 10*time.Millisecond, func(error) {})
	}()
	deadline := time.Now().Add(time.Second)
	for q.sweeps.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if q.sweeps.Load() < 2 {
		t.Fatalf("单轮 panic 不应打死清扫循环: sweeps=%d，want >=2", q.sweeps.Load())
	}
}
