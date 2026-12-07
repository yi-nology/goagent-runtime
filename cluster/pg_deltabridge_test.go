package cluster_test

import (
	"context"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/cluster"
)

// TestDeltaBridge 跨副本增量参考桥接：DeltaSink 写共享事件面，控制面按
// 游标补读；非增量事件只推进游标、不进结果。
func TestDeltaBridge(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	control, err := cluster.New(ctx, cluster.Config{
		Model:       &prefixedCounterModel{prefix: "control", tool: "计数器", final: "unused"},
		WaitTimeout: time.Second,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面: %v", err)
	}
	t.Cleanup(func() { _ = control.Close() })

	var sinkErr error
	bridge, err := cluster.NewDeltaBridge(control.Events(), cluster.WithDeltaError(func(err error) {
		sinkErr = err
	}))
	if err != nil {
		t.Fatalf("NewDeltaBridge: %v", err)
	}
	bridge.Sink(ctx, "sess-delta", map[string]any{"kind": "text", "text": "a"})
	bridge.Sink(ctx, "sess-delta", map[string]any{"kind": "text", "text": "b"})
	if sinkErr != nil {
		t.Fatalf("DeltaSink 写入失败: %v", sinkErr)
	}
	evs, cursor, err := bridge.Read(ctx, 0, 200)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(evs) != 2 || evs[0].Type != agentloop.EventContentDelta {
		t.Fatalf("增量读取不对: %+v", evs)
	}
	if cursor == 0 {
		t.Fatal("游标未推进")
	}

	// 非增量事件：只推进游标，不返回。
	if _, err := control.Events().Insert(ctx, eventbus.Event{
		SessionID: "sess-delta", Type: "other", Level: "info", OccurredAt: time.Now(),
	}); err != nil {
		t.Fatalf("插入非增量事件: %v", err)
	}
	evs, next, err := bridge.Read(ctx, cursor, 200)
	if err != nil {
		t.Fatalf("Read 非增量: %v", err)
	}
	if len(evs) != 0 {
		t.Fatalf("非增量事件不应返回: %+v", evs)
	}
	if next <= cursor {
		t.Fatalf("游标未越过非增量事件: %d → %d", cursor, next)
	}
	// 再读为空。
	evs, _, err = bridge.Read(ctx, next, 200)
	if err != nil || len(evs) != 0 {
		t.Fatalf("尾部再读应为空: evs=%+v err=%v", evs, err)
	}
}
