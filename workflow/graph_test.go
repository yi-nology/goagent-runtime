package workflow

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/yi-nology/goagent-kernel/checkpoint"
)

func mustGraph(t *testing.T, nodes ...Node) *Graph {
	t.Helper()
	g, err := NewGraph(nodes...)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	return g
}

func noopRun(Values) RunFunc {
	return func(context.Context, Input) (Values, error) { return Values{}, nil }
}

func TestGraphValidationFailsFast(t *testing.T) {
	cases := []struct {
		name  string
		nodes []Node
		want  string
	}{
		{
			name:  "空图",
			nodes: nil,
			want:  "没有任何节点",
		},
		{
			name: "节点 ID 重复",
			nodes: []Node{
				ScriptNode("a", noopRun(nil)),
				ScriptNode("a", noopRun(nil)),
			},
			want: "节点 ID 重复",
		},
		{
			name:  "空 ID",
			nodes: []Node{ScriptNode(" ", noopRun(nil))},
			want:  "ID 不能为空",
		},
		{
			name:  "类别不在词表",
			nodes: []Node{{ID: "a", Kind: "unknown"}},
			want:  "类别不在词表内",
		},
		{
			name:  "脚本节点缺执行体",
			nodes: []Node{{ID: "a", Kind: KindScript}},
			want:  "缺少执行体",
		},
		{
			name:  "Agent 节点缺执行体",
			nodes: []Node{{ID: "a", Kind: KindAgent}},
			want:  "缺少执行体",
		},
		{
			name:  "人工闸缺配置",
			nodes: []Node{{ID: "a", Kind: KindGate}},
			want:  "缺少 Gate 配置",
		},
		{
			name:  "子流程缺子图",
			nodes: []Node{{ID: "a", Kind: KindSubWorkflow}},
			want:  "缺少子图",
		},
		{
			name:  "显式依赖不存在",
			nodes: []Node{ScriptNode("a", noopRun(nil), WithDependsOn("missing"))},
			want:  "显式依赖不存在",
		},
		{
			name:  "自依赖",
			nodes: []Node{ScriptNode("a", noopRun(nil), WithDependsOn("a"))},
			want:  "依赖了自己",
		},
		{
			name: "输入引用不存在",
			nodes: []Node{
				ScriptNode("a", noopRun(nil), WithInputs(map[string]Binding{"x": Bind("missing", "v")})),
			},
			want: "引用了不存在的节点",
		},
		{
			name: "输入引用自己",
			nodes: []Node{
				ScriptNode("a", noopRun(nil), WithInputs(map[string]Binding{"x": Bind("a", "v")})),
			},
			want: "引用了自己的输出",
		},
		{
			name: "依赖环",
			nodes: []Node{
				ScriptNode("a", noopRun(nil), WithDependsOn("b")),
				ScriptNode("b", noopRun(nil), WithDependsOn("a")),
			},
			want: "依赖图存在环",
		},
		{
			name:  "尝试次数为负",
			nodes: []Node{ScriptNode("a", noopRun(nil), WithMaxAttempts(-1))},
			want:  "尝试次数不能为负",
		},
		{
			name:  "失败策略不在词表",
			nodes: []Node{ScriptNode("a", noopRun(nil), WithErrorPolicy("retry-forever"))},
			want:  "失败策略不在词表内",
		},
		{
			name: "绑定类型不在词表",
			nodes: []Node{
				ScriptNode("a", noopRun(nil)),
				ScriptNode("b", noopRun(nil), WithInputs(map[string]Binding{
					"x": {From: Ref{Node: "a", Field: "v"}, Type: "money"},
				})),
			},
			want: "期望类型不在词表内",
		},
		{
			name: "类别字段混用",
			nodes: []Node{
				ScriptNode("a", noopRun(nil)),
				{ID: "b", Kind: KindGate, Run: noopRun(nil), Gate: &Gate{}},
			},
			want: "类别字段混用",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewGraph(tc.nodes...)
			if err == nil {
				t.Fatalf("期望装配失败，实际通过")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("错误文本不含 %q: %v", tc.want, err)
			}
		})
	}
}

func TestReferenceImpliesDependencyAndIsolatedRoots(t *testing.T) {
	g := mustGraph(t,
		ScriptNode("a", noopRun(nil)),
		ScriptNode("b", noopRun(nil), WithInputs(map[string]Binding{
			"x": Bind("a", "v"),
		})),
		ScriptNode("c", noopRun(nil)),
	)
	deps := g.deps("b")
	if len(deps) != 1 || deps[0] != "a" {
		t.Fatalf("引用即依赖失效: %v", deps)
	}
	specs := g.stepDefs()
	if !specs[0].Isolated || len(specs[0].DependsOn) != 0 {
		t.Fatalf("根节点必须显式 Isolated（否则 BuildPlan 按有序链判失序）: %+v", specs[0])
	}
	if len(specs[1].DependsOn) != 1 || specs[1].DependsOn[0] != "a" || specs[1].Isolated {
		t.Fatalf("引用节点必须声明前驱: %+v", specs[1])
	}
	if !specs[2].Isolated {
		t.Fatalf("第二个根节点必须 Isolated: %+v", specs[2])
	}
}

func TestNewGraphCopiesMutableContainers(t *testing.T) {
	deps := []string{"a"}
	inputs := map[string]Binding{"x": Bind("a", "v")}
	g := mustGraph(t,
		ScriptNode("a", noopRun(nil)),
		ScriptNode("b", noopRun(nil), WithDependsOn(deps...), WithInputs(inputs)),
	)
	deps[0] = "hacked"
	delete(inputs, "x")
	if got := g.deps("b"); len(got) != 1 || got[0] != "a" {
		t.Fatalf("构造后改动入参影响了图: %v", got)
	}
}

func TestValueTypeContract(t *testing.T) {
	cases := []struct {
		name string
		v    Value
		ok   bool
	}{
		{name: "string", v: String("x"), ok: true},
		{name: "number", v: Number(1.5), ok: true},
		{name: "int", v: Int(42), ok: true},
		{name: "bool", v: Bool(true), ok: true},
		{name: "json", v: MustJSON(map[string]any{"a": 1}), ok: true},
		{name: "类型与内容不符", v: Value{Type: TypeString, Raw: json.RawMessage(`1`)}, ok: false},
		{name: "空内容", v: Value{Type: TypeString}, ok: false},
		{name: "非法 JSON", v: Value{Type: TypeJSON, Raw: json.RawMessage(`{`)}, ok: false},
		{name: "未知类型", v: Value{Type: "money", Raw: json.RawMessage(`1`)}, ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.v.Validate()
			if tc.ok && err != nil {
				t.Fatalf("期望通过，实际 %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("期望报错，实际通过")
			}
		})
	}

	// 稳定 JSON 形态：同一值逐字相同（golden/快照对账的前提）。
	a, err := json.Marshal(String("x"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(a), `{"type":"string","value":"x"}`; got != want {
		t.Fatalf("Value 的 JSON 形态漂移: got %s want %s", got, want)
	}
	if _, err := Int(1).AsInt(); err != nil {
		t.Fatalf("AsInt 失败: %v", err)
	}
	if _, err := Number(1.5).AsInt(); err == nil {
		t.Fatalf("小数按整数读取必须报错（不静默截断）")
	}
	if _, err := String("x").AsNumber(); err == nil {
		t.Fatalf("string 按 number 读取必须报错")
	}
}

func TestPlanGoldenAndDeterministic(t *testing.T) {
	g := mustGraph(t,
		ScriptNode("a", noopRun(nil)),
		ScriptNode("b", noopRun(nil), WithDependsOn("a")),
		ScriptNode("c", noopRun(nil), WithDependsOn("a")),
		ScriptNode("d", noopRun(nil), WithDependsOn("b", "c")),
	)
	store := newMemStore(t)
	ctx := context.Background()
	if err := store.SaveIfNewer(ctx, checkpoint.Snapshot{
		RunID: "golden", Seq: 1, Status: "running", Done: []string{"a"},
	}); err != nil {
		t.Fatalf("写快照失败: %v", err)
	}
	eng, err := New(Config{Store: store}, g)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := eng.Plan(ctx, "golden")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"run":["b","c","d"],"skip":["a"],"waves":[["b","c"],["d"]],"blocked":false,"anomalies":[]}`
	if string(raw) != want {
		t.Fatalf("计划不是逐字确定:\n got %s\nwant %s", raw, want)
	}
	// 同一输入 + 同一快照，多次计算逐字相同。
	for i := 0; i < 3; i++ {
		again, err := eng.Plan(ctx, "golden")
		if err != nil {
			t.Fatal(err)
		}
		rawAgain, _ := json.Marshal(again)
		if string(rawAgain) != want {
			t.Fatalf("第 %d 次计划漂移: %s", i+2, rawAgain)
		}
	}
	// 另一台执行器（同存同图）读同一快照，计划同样逐字相同。
	eng2, err := New(Config{Store: store}, g)
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := eng2.Plan(ctx, "golden")
	if err != nil {
		t.Fatal(err)
	}
	raw2, _ := json.Marshal(plan2)
	if string(raw2) != want {
		t.Fatalf("另一执行器的计划漂移: %s", raw2)
	}
}

func TestPlanFirstRunAllIsolatedRootsInOneWave(t *testing.T) {
	g := mustGraph(t,
		ScriptNode("a", noopRun(nil)),
		ScriptNode("b", noopRun(nil)),
		ScriptNode("c", noopRun(nil), WithDependsOn("a", "b")),
	)
	eng, err := New(Config{Store: newMemStore(t)}, g)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := eng.Plan(context.Background(), "fresh")
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Waves) != 2 || len(plan.Waves[0]) != 2 || plan.Waves[1][0] != "c" {
		t.Fatalf("分波不正确: %+v", plan.Waves)
	}
	if plan.Blocked {
		t.Fatalf("首次执行不应被阻断")
	}
}
