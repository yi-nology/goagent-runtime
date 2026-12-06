package cluster_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/scheduling"

	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// quotaGate 记录同时在执行的调用数（配额不超卖的可观测证据），并阻塞到
// release 关闭。
type quotaGate struct {
	entered chan struct{}
	release chan struct{}
	active  atomic.Int64
	max     atomic.Int64
}

func newQuotaGate() *quotaGate {
	return &quotaGate{entered: make(chan struct{}, 8), release: make(chan struct{})}
}

func (g *quotaGate) handler(context.Context, []byte) (string, error) {
	n := g.active.Add(1)
	for {
		old := g.max.Load()
		if n <= old || g.max.CompareAndSwap(old, n) {
			break
		}
	}
	g.entered <- struct{}{}
	<-g.release
	g.active.Add(-1)
	return "ok", nil
}

// TestClusterQuotaNoOversell 配额原语接到执行前：余额不足的任务被归还、
// 不执行；一个额度只允许一个任务在跑（第二个在第一个释放后才开始）。
func TestClusterQuotaNoOversell(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	quota, err := scheduling.NewMemQuotaStore(map[string]int64{"slot": 1})
	if err != nil {
		t.Fatalf("建配额账本: %v", err)
	}
	gate := newQuotaGate()
	c, err := cluster.New(ctx, cluster.Config{
		Model:         newCounterModel("闸门", "完成"),
		Tools:         []pipeline.Tool{{Name: "闸门", Safe: true, Handler: gate.handler}},
		Workers:       2,
		PollInterval:  30 * time.Millisecond,
		LeaseTTL:      5 * time.Second,
		WaitTimeout:   15 * time.Second,
		Quota:         quota,
		QuotaResource: "slot",
		QuotaAmount:   1,
		Schema:        schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配集群: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动集群: %v", err)
	}

	if err := c.Submit(ctx, "sess-quota-1", "一"); err != nil {
		t.Fatal(err)
	}
	if err := c.Submit(ctx, "sess-quota-2", "二"); err != nil {
		t.Fatal(err)
	}
	// 一个任务进入执行体。
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("第一个任务没有开始（配额预占失败？）")
	}
	// 第二个任务拿不到额度：不进入执行体。
	time.Sleep(250 * time.Millisecond)
	select {
	case <-gate.entered:
		t.Fatal("配额已满却出现第二个并发执行（超卖）")
	default:
	}
	if got := gate.max.Load(); got != 1 {
		t.Fatalf("并发执行数 = %d，want 1", got)
	}

	close(gate.release)
	for _, id := range []string{"sess-quota-1", "sess-quota-2"} {
		res, err := c.Wait(ctx, id)
		if err != nil {
			t.Fatalf("等待 %s: %v", id, err)
		}
		if res.Status != "succeeded" || res.Final != "完成" {
			t.Fatalf("%s 结果不对: %+v", id, res)
		}
	}
	if got := gate.max.Load(); got != 1 {
		t.Fatalf("峰值并发 = %d，want 1（配额未兑现）", got)
	}
}
