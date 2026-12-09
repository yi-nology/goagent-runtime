// gc_test.go —— 回收判据的用例（issue #181）。
//
// 覆盖判据三条主线：
//
//   - **下游未终结 ⇒ 删除被拒**（血缘感知：删了输入，下游的输入引用就悬空）；
//   - **全部终态且已归档 ⇒ 可回收**；
//   - **悬空引用 ⇒ fail-closed**（说不准就不删）。
//
// 夹具用合成数据（不连任何真实存储）。
package artifactstore

import (
	"context"
	"testing"

	"github.com/yi-nology/goagent-kernel/artifact"
)

// fakeReacher 回收判据的读面替身（产物全集 + 血缘 + 下游 + 持有者）。
type fakeReacher struct {
	refs      []artifact.Ref
	lineage   map[string]artifact.Lineage
	derived   map[string][]artifact.Ref
	holders   map[string][]Holder
	holdersEr map[string]error
}

func (r *fakeReacher) Artifacts(context.Context) ([]artifact.Ref, error) {
	return r.refs, nil
}

func (r *fakeReacher) Lineage(_ context.Context, ref artifact.Ref) (artifact.Lineage, error) {
	if l, ok := r.lineage[ref.ID]; ok {
		return l, nil
	}
	return artifact.Lineage{Artifact: ref}, nil
}

func (r *fakeReacher) Derived(_ context.Context, input artifact.Ref) ([]artifact.Ref, error) {
	return r.derived[input.ID], nil
}

func (r *fakeReacher) Holders(_ context.Context, ref artifact.Ref) ([]Holder, error) {
	if err, ok := r.holdersEr[ref.ID]; ok {
		return nil, err
	}
	return r.holders[ref.ID], nil
}

// refOf 造一个引用（内容固定 ⇒ 摘要固定）。
func refOf(id string) artifact.Ref {
	return artifact.NewRef(id, []byte("content-of-"+id))
}

// tombstoneRecorder 墓碑面替身（记录被墓碑化的引用）。
type tombstoneRecorder struct {
	tombstoned []string
	err        error
}

func (t *tombstoneRecorder) Tombstone(_ context.Context, ref artifact.Ref) error {
	if t.err != nil {
		return t.err
	}
	t.tombstoned = append(t.tombstoned, ref.ID)
	return nil
}

// TestGCDecisionAllTerminalArchived 全终态且已归档 ⇒ 可回收。
func TestGCDecisionAllTerminalArchived(t *testing.T) {
	ref := refOf("a1")
	r := &fakeReacher{
		refs:    []artifact.Ref{ref},
		holders: map[string][]Holder{"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: true}}},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, err := c.Plan(context.Background())
	if err != nil {
		t.Fatalf("判据失败: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("应有 1 条裁决，实得 %d", len(decisions))
	}
	if !decisions[0].Reclaimable || decisions[0].Reason != ReclaimOK {
		t.Fatalf("全终态且已归档 ⇒ 应可回收，实得 %+v", decisions[0])
	}
}

// TestGCDecisionHolderNotTerminal 持有者未终态 ⇒ 拒。
func TestGCDecisionHolderNotTerminal(t *testing.T) {
	ref := refOf("a1")
	r := &fakeReacher{
		refs:    []artifact.Ref{ref},
		holders: map[string][]Holder{"a1": {{Kind: "run", ID: "r1", Terminal: false, Archived: true}}},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	if decisions[0].Reclaimable || decisions[0].Reason != ReclaimHolderNotTerminal {
		t.Fatalf("持有者未终态 ⇒ 应拒，实得 %+v", decisions[0])
	}
}

// TestGCDecisionHolderNotArchived 持有者终态但未归档 ⇒ 拒。
func TestGCDecisionHolderNotArchived(t *testing.T) {
	ref := refOf("a1")
	r := &fakeReacher{
		refs:    []artifact.Ref{ref},
		holders: map[string][]Holder{"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: false}}},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	if decisions[0].Reclaimable || decisions[0].Reason != ReclaimHolderNotArchived {
		t.Fatalf("持有者未归档 ⇒ 应拒，实得 %+v", decisions[0])
	}
}

// TestGCDecisionHolderUnresolved 持有者读不出来 ⇒ fail-closed。
func TestGCDecisionHolderUnresolved(t *testing.T) {
	ref := refOf("a1")
	r := &fakeReacher{
		refs:      []artifact.Ref{ref},
		holdersEr: map[string]error{"a1": errFake},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	if decisions[0].Reclaimable || decisions[0].Reason != ReclaimHolderUnresolved {
		t.Fatalf("持有者读不出来 ⇒ 应 fail-closed，实得 %+v", decisions[0])
	}
}

// TestGCDecisionNoHolder 无人持有 ⇒ 从严策略拒（判据无从证明）。
func TestGCDecisionNoHolder(t *testing.T) {
	ref := refOf("a1")
	r := &fakeReacher{refs: []artifact.Ref{ref}, holders: map[string][]Holder{}}
	strict := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := strict.Plan(context.Background())
	if decisions[0].Reclaimable || decisions[0].Reason != ReclaimNoHolder {
		t.Fatalf("无人持有 ⇒ 从严策略应拒，实得 %+v", decisions[0])
	}
	lenient := NewCollector(r, nil, LenientReclaimPolicy())
	decisions, _ = lenient.Plan(context.Background())
	if !decisions[0].Reclaimable {
		t.Fatalf("从宽策略下无人持有 ⇒ 可回收，实得 %+v", decisions[0])
	}
}

// TestGCDecisionDownstreamAlive 下游未终结 ⇒ 删除被拒（血缘感知）。
func TestGCDecisionDownstreamAlive(t *testing.T) {
	input := refOf("a1")
	down := refOf("b1")
	r := &fakeReacher{
		refs:    []artifact.Ref{input, down},
		derived: map[string][]artifact.Ref{"a1": {down}},
		holders: map[string][]Holder{
			"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: true}},
			"b1": {{Kind: "run", ID: "r2", Terminal: false, Archived: false}},
		},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	byID := map[string]ReclaimDecision{}
	for _, d := range decisions {
		byID[d.Ref.ID] = d
	}
	if byID["a1"].Reclaimable {
		t.Fatalf("下游还活着 ⇒ 输入不得被回收，实得 %+v", byID["a1"])
	}
	if byID["a1"].Reason != ReclaimDownstreamAlive {
		t.Fatalf("原因应是下游仍活着，实得 %+v", byID["a1"])
	}
	if byID["b1"].Reclaimable {
		t.Fatalf("下游自身（持有者未终态）应被判不可回收，实得 %+v", byID["b1"])
	}
	if byID["b1"].Reason != ReclaimHolderNotTerminal {
		t.Fatalf("下游自身的原因应是持有者未终态，实得 %+v", byID["b1"])
	}
}

// TestGCDecisionDownstreamAllDead 输入的下游全部死透 ⇒ 输入可回收。
func TestGCDecisionDownstreamAllDead(t *testing.T) {
	input := refOf("a1")
	down := refOf("b1")
	r := &fakeReacher{
		refs:    []artifact.Ref{input, down},
		derived: map[string][]artifact.Ref{"a1": {down}},
		holders: map[string][]Holder{
			"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: true}},
			"b1": {{Kind: "run", ID: "r2", Terminal: true, Archived: true}},
		},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	for _, d := range decisions {
		if !d.Reclaimable {
			t.Fatalf("全死透时应可回收，实得 %+v", d)
		}
	}
}

// TestGCDecisionDanglingReference 悬空引用 ⇒ fail-closed（不删）。
func TestGCDecisionDanglingReference(t *testing.T) {
	input := refOf("a1")
	r := &fakeReacher{
		refs:    []artifact.Ref{input},
		derived: map[string][]artifact.Ref{"a1": {refOf("ghost")}},
		holders: map[string][]Holder{"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: true}}},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, _ := c.Plan(context.Background())
	if decisions[0].Reclaimable || decisions[0].Reason != ReclaimDanglingReference {
		t.Fatalf("悬空引用 ⇒ 应 fail-closed，实得 %+v", decisions[0])
	}
}

// TestGCDecisionLineageCycle 血缘成环 ⇒ fail-closed（不无限递归）。
func TestGCDecisionLineageCycle(t *testing.T) {
	a := refOf("a1")
	b := refOf("b1")
	r := &fakeReacher{
		refs:    []artifact.Ref{a, b},
		derived: map[string][]artifact.Ref{"a1": {b}, "b1": {a}},
		holders: map[string][]Holder{
			"a1": {{Kind: "run", ID: "r1", Terminal: true, Archived: true}},
			"b1": {{Kind: "run", ID: "r2", Terminal: true, Archived: true}},
		},
	}
	c := NewCollector(r, nil, StrictReclaimPolicy())
	decisions, err := c.Plan(context.Background())
	if err != nil {
		t.Fatalf("判据失败: %v", err)
	}
	for _, d := range decisions {
		if d.Reclaimable {
			t.Fatalf("血缘成环 ⇒ 应 fail-closed，实得 %+v", d)
		}
	}
}

// TestGCCollectTombstonesOnlyReclaimable Collect 只墓碑化可回收的产物；
// 失败不静默（留在原地，进 Failed）。
func TestGCCollectTombstonesOnlyReclaimable(t *testing.T) {
	alive := refOf("a1")
	dead := refOf("a2")
	r := &fakeReacher{
		refs: []artifact.Ref{alive, dead},
		holders: map[string][]Holder{
			"a1": {{Kind: "run", ID: "r1", Terminal: false, Archived: false}},
			"a2": {{Kind: "run", ID: "r2", Terminal: true, Archived: true}},
		},
	}
	rec := &tombstoneRecorder{}
	c := NewCollector(r, rec, StrictReclaimPolicy())
	report, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("回收失败: %v", err)
	}
	if len(report.Reclaimed) != 1 || report.Reclaimed[0].ID != "a2" {
		t.Fatalf("只应回收 a2，实得 %+v", report.Reclaimed)
	}
	if len(rec.tombstoned) != 1 || rec.tombstoned[0] != "a2" {
		t.Fatalf("墓碑面只应被调用一次（a2），实得 %v", rec.tombstoned)
	}
	if len(report.Skipped) != 1 || report.Skipped[0].Ref.ID != "a1" {
		t.Fatalf("跳过清单应含 a1，实得 %+v", report.Skipped)
	}
}

// TestGCCollectReportsFailure 墓碑化失败 ⇒ 记进 Failed（不静默）。
func TestGCCollectReportsFailure(t *testing.T) {
	dead := refOf("a2")
	r := &fakeReacher{
		refs:    []artifact.Ref{dead},
		holders: map[string][]Holder{"a2": {{Kind: "run", ID: "r2", Terminal: true, Archived: true}}},
	}
	rec := &tombstoneRecorder{err: errFake}
	c := NewCollector(r, rec, StrictReclaimPolicy())
	report, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("回收失败: %v", err)
	}
	if len(report.Reclaimed) != 0 {
		t.Fatalf("失败时不得算已回收: %+v", report.Reclaimed)
	}
	if _, ok := report.Failed["a2"]; !ok {
		t.Fatalf("失败必须可见: %+v", report.Failed)
	}
}

// errFake 判据用的合成错误。
var errFake = errFakeType{}

type errFakeType struct{}

func (errFakeType) Error() string { return "合成失败" }
