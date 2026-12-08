package workflow

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/sop"
)

type fakeBinder struct {
	records map[string]sop.StepRecord
	current map[string]artifact.Ref
	err     error
}

func (f *fakeBinder) Records(context.Context, string) (map[string]sop.StepRecord, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.records, nil
}

func (f *fakeBinder) CurrentRefs(context.Context, string) (map[string]artifact.Ref, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.current, nil
}

func ref(id, content string) artifact.Ref { return artifact.NewRef(id, []byte(content)) }

func forkGraph(t *testing.T, counters map[string]*atomic.Int32) *Graph {
	node := func(id string, opts ...NodeOption) Node {
		return ScriptNode(id, func(context.Context, Input) (Values, error) {
			counters[id].Add(1)
			return Values{"v": Int(1)}, nil
		}, opts...)
	}
	return mustGraph(t,
		node("a"),
		node("b", WithInputs(map[string]Binding{"v": Bind("a", "v")})),
		node("c"),
		node("d", WithInputs(map[string]Binding{"v": Bind("c", "v")})),
	)
}

func TestStaleCascadesByArtifactDigest(t *testing.T) {
	store := newMemStore(t)
	counters := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "d": {}}
	g := forkGraph(t, counters)
	a1, b1, c1, d1 := ref("artifact:a", "v1"), ref("artifact:b", "v1"), ref("artifact:c", "v1"), ref("artifact:d", "v1")
	binder := &fakeBinder{
		records: map[string]sop.StepRecord{
			"a": {Output: &a1},
			"b": {Inputs: map[sop.StepID]artifact.Ref{"a": a1}, Output: &b1},
			"c": {Output: &c1},
			"d": {Inputs: map[sop.StepID]artifact.Ref{"c": c1}, Output: &d1},
		},
		current: map[string]artifact.Ref{
			"a": ref("artifact:a", "v2"), // 上游产物被覆盖
			"b": b1,
			"c": c1,
			"d": d1,
		},
	}
	eng, err := New(Config{Store: store, Artifacts: binder}, g)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	ctx := context.Background()
	if _, err := eng.Run(ctx, "stale-1", nil); err != nil {
		t.Fatalf("首次 Run 失败: %v", err)
	}

	stale, err := eng.Stale(ctx, "stale-1")
	if err != nil {
		t.Fatalf("Stale 失败: %v", err)
	}
	if got := strings.Join(stale, ","); got != "a,b" {
		t.Fatalf("失效集 = %q（期望 a,b；并行分支 c/d 应保留）", got)
	}

	if _, err := eng.Rerun(ctx, "stale-1"); err != nil {
		t.Fatalf("Rerun 失败: %v", err)
	}
	if counters["a"].Load() != 2 || counters["b"].Load() != 2 {
		t.Fatalf("失效节点未重跑：a=%d b=%d", counters["a"].Load(), counters["b"].Load())
	}
	if counters["c"].Load() != 1 || counters["d"].Load() != 1 {
		t.Fatalf("未受影响的并行分支被重跑：c=%d d=%d", counters["c"].Load(), counters["d"].Load())
	}
}

func TestStaleMissingRecordIsFailClosed(t *testing.T) {
	store := newMemStore(t)
	counters := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "d": {}}
	g := forkGraph(t, counters)
	b1, c1, d1 := ref("artifact:b", "v1"), ref("artifact:c", "v1"), ref("artifact:d", "v1")
	a1 := ref("artifact:a", "v1")
	binder := &fakeBinder{
		records: map[string]sop.StepRecord{
			// a 缺记录：无法判定 ⇒ fail-closed（a 及其下游 b 进重开集）
			"b": {Inputs: map[sop.StepID]artifact.Ref{"a": a1}, Output: &b1},
			"c": {Output: &c1},
			"d": {Inputs: map[sop.StepID]artifact.Ref{"c": c1}, Output: &d1},
		},
		current: map[string]artifact.Ref{"a": a1, "b": b1, "c": c1, "d": d1},
	}
	eng, err := New(Config{Store: store, Artifacts: binder}, g)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	ctx := context.Background()
	if _, err := eng.Run(ctx, "stale-2", nil); err != nil {
		t.Fatalf("首次 Run 失败: %v", err)
	}
	stale, err := eng.Stale(ctx, "stale-2")
	if err != nil {
		t.Fatalf("Stale 失败: %v", err)
	}
	if got := strings.Join(stale, ","); got != "a,b" {
		t.Fatalf("缺记录应 fail-closed：%q", got)
	}
}

func TestStaleNilBinderKeepsLegacyBehavior(t *testing.T) {
	store := newMemStore(t)
	counters := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "d": {}}
	g := forkGraph(t, counters)
	eng := mustEngine(t, store, g)
	ctx := context.Background()
	if _, err := eng.Run(ctx, "stale-3", nil); err != nil {
		t.Fatalf("首次 Run 失败: %v", err)
	}
	if stale, err := eng.Stale(ctx, "stale-3"); err != nil || stale != nil {
		t.Fatalf("nil binder 应返回空失效集：%v %v", stale, err)
	}
	if _, err := eng.Rerun(ctx, "stale-3"); err != nil {
		t.Fatalf("Rerun 失败: %v", err)
	}
	if counters["a"].Load() != 1 || counters["b"].Load() != 1 {
		t.Fatal("nil binder 不应触发摘要重跑")
	}
}

func TestStaleBinderErrorIsFailClosed(t *testing.T) {
	store := newMemStore(t)
	counters := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "d": {}}
	g := forkGraph(t, counters)
	eng, err := New(Config{Store: store, Artifacts: &fakeBinder{err: errors.New("storage down")}}, g)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	ctx := context.Background()
	if _, err := eng.Run(ctx, "stale-4", nil); err != nil {
		t.Fatalf("首次 Run 失败: %v", err)
	}
	if _, err := eng.Rerun(ctx, "stale-4"); err == nil {
		t.Fatal("binder 故障时 Rerun 应 fail-closed")
	}
	if counters["a"].Load() != 1 {
		t.Fatal("判定失败时不应重跑任何节点")
	}
}

// TestStalePartialRecordMissingDepIsFailClosed 对齐 kernel v0.87.0（#612）：
// 节点存在 StepRecord、但 Inputs 漏记未跳过的有效前驱时，必须 fail-closed
// 判该节点失效并重跑（不能把漏记的前驱静默当成「无产物依赖」）。
func TestStalePartialRecordMissingDepIsFailClosed(t *testing.T) {
	store := newMemStore(t)
	counters := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "d": {}}
	g := forkGraph(t, counters)
	a1, b1, c1, d1 := ref("artifact:a", "v1"), ref("artifact:b", "v1"), ref("artifact:c", "v1"), ref("artifact:d", "v1")
	binder := &fakeBinder{
		records: map[string]sop.StepRecord{
			"a": {Output: &a1},
			// b 依赖前驱 a，但记录只写了 Output、漏记 Inputs["a"]（部分记录）。
			"b": {Output: &b1},
			"c": {Output: &c1},
			"d": {Inputs: map[sop.StepID]artifact.Ref{"c": c1}, Output: &d1},
		},
		current: map[string]artifact.Ref{"a": a1, "b": b1, "c": c1, "d": d1},
	}
	eng, err := New(Config{Store: store, Artifacts: binder}, g)
	if err != nil {
		t.Fatalf("装配执行器失败: %v", err)
	}
	ctx := context.Background()
	if _, err := eng.Run(ctx, "stale-5", nil); err != nil {
		t.Fatalf("首次 Run 失败: %v", err)
	}
	stale, err := eng.Stale(ctx, "stale-5")
	if err != nil {
		t.Fatalf("Stale 失败: %v", err)
	}
	if got := strings.Join(stale, ","); got != "b" {
		t.Fatalf("部分记录漏记前驱应 fail-closed 判 b 失效，实得 %q", got)
	}
	if _, err := eng.Rerun(ctx, "stale-5"); err != nil {
		t.Fatalf("Rerun 失败: %v", err)
	}
	if counters["b"].Load() != 2 {
		t.Fatalf("漏记前驱的 b 未重跑：b=%d", counters["b"].Load())
	}
	if counters["a"].Load() != 1 || counters["c"].Load() != 1 || counters["d"].Load() != 1 {
		t.Fatalf("其余完整记录节点不应重跑：a=%d c=%d d=%d",
			counters["a"].Load(), counters["c"].Load(), counters["d"].Load())
	}
}
