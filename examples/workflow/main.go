// workflow —— Workflow Agent 入口样例：真实定步执行器（依赖图 + 续跑 +
// 变量传递 + 并行汇聚 + 条件分支）。
//
// 与旧样例的区别（ADR-0010 / ADR-0014）：流程不再是一串手写 Go 调用，
// 而是 `workflow.Graph`：
//
//	extract ──> validate ──┬──> check_a ──┐
//	                        └──> check_b ──┴──> join ──> review(条件) ──> summary(Agent)
//
// 控制流力学组合 oekit/workflow（Pipe / Parallel / Switch / Async），判据
// （续跑、依赖可信边界、重开）全部来自 kernel checkpoint。
//
//	CGO_ENABLED=0 go run ./examples/workflow
//
// 生命周期: Experimental（v0.11.0 起升级为真实执行器样例；ADR-0014）
package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/pipeline"
	"github.com/yi-nology/goagent-runtime/preset"
	"github.com/yi-nology/goagent-runtime/runtime"
	"github.com/yi-nology/goagent-runtime/storage"
	"github.com/yi-nology/goagent-runtime/workflow"
)

// echoModel 脚本化假模型：把最后一条用户消息回显成终稿（零外网）。
type echoModel struct{}

func (echoModel) Chat(_ context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == chat.RoleUser {
			return chat.ChatResponse{Content: "汇总：" + req.Messages[i].Content}, nil
		}
	}
	return chat.ChatResponse{Content: "汇总：无输入"}, nil
}

func main() {
	ctx := context.Background()

	// Step 1 提取 → Step 2 校验 → 并行查 A/B 仓 → 汇聚 → 条件复核 → Agent 汇总。
	graph, err := workflow.NewGraph(
		workflow.ScriptNode("extract", extract, workflow.WithLabel("提取订单")),
		workflow.ScriptNode("validate", validate, workflow.WithLabel("校验订单"),
			workflow.WithInputs(map[string]workflow.Binding{
				"qty": workflow.BindTyped("extract", "qty", workflow.TypeNumber),
			})),
		workflow.ScriptNode("check_a", checkWarehouse("A", 50), workflow.WithLabel("查 A 仓"),
			workflow.WithDependsOn("validate")),
		workflow.ScriptNode("check_b", checkWarehouse("B", 5), workflow.WithLabel("查 B 仓"),
			workflow.WithDependsOn("validate")),
		workflow.ScriptNode("join", join, workflow.WithLabel("汇聚库存"),
			workflow.WithInputs(map[string]workflow.Binding{
				"stock_a": workflow.BindTyped("check_a", "stock", workflow.TypeNumber),
				"stock_b": workflow.BindTyped("check_b", "stock", workflow.TypeNumber),
				"qty":     workflow.BindTyped("validate", "qty", workflow.TypeNumber),
			})),
		// 条件分支：库存不足才需要人工复核（本样例库存充足 ⇒ skipped）。
		workflow.ScriptNode("review", review, workflow.WithLabel("人工复核"),
			workflow.WithDependsOn("join"),
			workflow.WithWhen(func(_ context.Context, in workflow.Input) (bool, error) {
				enough, err := in.Values["enough"].AsBool()
				return !enough, err
			}),
			workflow.WithInputs(map[string]workflow.Binding{
				"enough": workflow.BindTyped("join", "enough", workflow.TypeBool),
			})),
		workflow.AgentNode("summary", summaryPrompt, runAgent,
			workflow.WithInputs(map[string]workflow.Binding{
				"id":     workflow.BindTyped("extract", "id", workflow.TypeString),
				"total":  workflow.BindTyped("join", "total", workflow.TypeNumber),
				"enough": workflow.BindTyped("join", "enough", workflow.TypeBool),
			})),
	)
	if err != nil {
		log.Fatal(err)
	}

	engine, err := workflow.New(workflow.Config{
		Store: storage.NewMem().Checkpoints(),
	}, graph)
	if err != nil {
		log.Fatal(err)
	}

	runID := "workflow-example"
	plan, err := engine.Plan(ctx, runID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Plan: run=%v waves=%v\n", plan.Run, plan.Waves)

	res, err := engine.Run(ctx, runID, workflow.Values{
		"order": workflow.String("订单 #1024：A 仓 42 件，B 仓 7 件"),
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, step := range res.Steps {
		fmt.Printf("Step %-9s %-10s %s\n", step.ID, step.Status, step.Label)
	}
	final, _ := res.Output("summary", "final")
	text, _ := final.AsString()
	fmt.Println("流程完成：", text)
	fmt.Printf("Run %s 状态=%s，共 %d 个 Step\n", res.RunID, res.Status, len(res.Steps))
}

// extract Step 1：从原文提取订单（确定性字符串处理）。
func extract(_ context.Context, in workflow.Input) (workflow.Values, error) {
	rawVal, ok := in.Run["order"]
	if !ok {
		return nil, fmt.Errorf("缺少根输入 order")
	}
	raw, err := rawVal.AsString()
	if err != nil {
		return nil, err
	}
	id := ""
	if i := strings.Index(raw, "#"); i >= 0 {
		id = raw[i:]
		if j := strings.Index(id, "："); j >= 0 {
			id = id[:j]
		}
	}
	qty := 0
	if i := strings.Index(raw, "A 仓 "); i >= 0 {
		if _, err := fmt.Sscanf(raw[i+len("A 仓 "):], "%d", &qty); err != nil {
			return nil, fmt.Errorf("解析 A 仓数量失败: %w", err)
		}
	}
	return workflow.Values{
		"id":  workflow.String(id),
		"qty": workflow.Int(int64(qty)),
	}, nil
}

// validate Step 2：确定性校验（数量必须为正）。
func validate(_ context.Context, in workflow.Input) (workflow.Values, error) {
	qty, err := in.Values["qty"].AsInt()
	if err != nil {
		return nil, err
	}
	if qty <= 0 {
		return nil, fmt.Errorf("数量非法: %d", qty)
	}
	return workflow.Values{"qty": workflow.Int(qty)}, nil
}

// checkWarehouse 并行查仓：两个节点互不依赖，由 ParallelFlow 并发执行。
func checkWarehouse(name string, stock int64) workflow.RunFunc {
	return func(context.Context, workflow.Input) (workflow.Values, error) {
		return workflow.Values{
			"warehouse": workflow.String(name),
			"stock":     workflow.Int(stock),
		}, nil
	}
}

// join 汇聚：把两路并行结果与订单数量合起来算是否可履约。
func join(_ context.Context, in workflow.Input) (workflow.Values, error) {
	a, err := in.Values["stock_a"].AsInt()
	if err != nil {
		return nil, err
	}
	b, err := in.Values["stock_b"].AsInt()
	if err != nil {
		return nil, err
	}
	qty, err := in.Values["qty"].AsInt()
	if err != nil {
		return nil, err
	}
	total := a + b
	return workflow.Values{
		"total":  workflow.Int(total),
		"enough": workflow.Bool(total >= qty),
	}, nil
}

// review 条件分支：仅库存不足时执行（本样例被跳过）。
func review(_ context.Context, _ workflow.Input) (workflow.Values, error) {
	return workflow.Values{"reviewed": workflow.Bool(true)}, nil
}

// summaryPrompt 把结构化变量拼成 Agent 提示词。
func summaryPrompt(_ context.Context, in workflow.Input) (string, error) {
	id, _ := in.Values["id"].AsString()
	total, _ := in.Values["total"].AsInt()
	enough, _ := in.Values["enough"].AsBool()
	verdict := "库存不足，需人工复核"
	if enough {
		verdict = "库存充足，可直接履约"
	}
	return fmt.Sprintf("订单 %s：可用库存 %d 件，%s。请用一句话汇总。", id, total, verdict), nil
}

// runAgent Agent 节点：步骤内跑一次标准 Agent Run（preset.Simple 走
// agentloop 的回合链；工具副作用仍走 pipeline 幂等闸）。
func runAgent(ctx context.Context, prompt string) (string, error) {
	res, err := preset.Simple(ctx, runtime.Config{
		Model: echoModel{},
		Tools: []pipeline.Tool{{
			Name: "noop",
			Handler: func(context.Context, []byte) (string, error) {
				return "", nil
			},
		}},
	}, "workflow-example-summary", prompt)
	if err != nil {
		return "", err
	}
	return res.Final, nil
}
