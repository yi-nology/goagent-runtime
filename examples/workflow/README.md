# Workflow Agent（定步执行器）

固定流程、明确依赖、确定性推进：**依赖图决定下一步**（不是模型决定），只在
需要语言能力的那一步嵌一个 Agent Run。

```
extract ──> validate ──┬──> check_a ──┐
                       └──> check_b ──┴──> join ──> review(条件) ──> summary(Agent)
```

样例覆盖：变量传递（类型化引用）、并行汇聚（`check_a` / `check_b` 同波并发）、
条件分支（库存不足才执行 `review`）、Agent 步骤（`preset.Simple` → agentloop）。

```bash
CGO_ENABLED=0 go run ./examples/workflow
```

- 执行器：`github.com/yi-nology/goagent-runtime/workflow`（ADR-0014）；
- 控制流力学：`github.com/oekit/workflow`（Pipe / Parallel / Switch / Async）；
- 判据：goagent-kernel `checkpoint.BuildPlan`（续跑与依赖可信边界）、
  `contract` 状态词表、`eventbus` 事件面；
- 工具副作用仍走 `pipeline` 幂等闸——换执行模型不换闸。

tier 5 · 依赖仓：goagent-kernel（tier 4）+ oekit/workflow（矩阵内）。