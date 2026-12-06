---
title: ADR-0014 · 定步执行器装配与 `workflow` 命名裁决
description: 定步执行器以 `workflow` 包落地——图决定下一步，力学组合 `oekit/workflow`，续跑/重开/陈旧拒绝全用 kernel 判据；`pipeline` 仍是工具副作用闸，两义不再同名。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳（Accepted） |
| **日期** | 2026-12-06（runtime#80：SOP / Pipeline 执行器装配） |
| **背景** | ADR-0010 把 Loop 与 Pipeline 两种执行模型分立，并给 Pipeline 执行器定了「条件立项」：有真实消费方（固定步骤 + 明确依赖 + 需要恢复语义）才建。条件现已满足——宿主侧已有生产运行的图工作流（条件分支、人工审批、节点重跑），只能把引擎留在宿主，无法复用本仓的 Run/Step/Checkpoint/Event 语义。同时仓内有两个必须正视的事实：① `pipeline` 这个名字已被工具注册与副作用施加占用，新执行器不能同名两义；② 本仓依赖的 kernel 版本没有 `BuildPlanWithOptions` / `Reopen`，节点重跑与依赖级联**不能**另写一套判据，必须用现有 `checkpoint.BuildPlan` 表达。 |
| **决策** | ① **包名 `workflow`**（避开 `pipeline` 同名两义），定位是 Pipeline 执行模型的**装配层**：身份/生命周期/持久化/变量/组合，控制流力学组合 `github.com/oekit/workflow`（Pipe / Parallel / Async / Switch），本仓不实现第二套流程引擎。② **依赖图决定下一步**：`Graph` 由 `Node` 组成，前驱来自显式 `DependsOn` ∪ 输入引用（引用即依赖，变量能读到的上游一定在执行顺序与恢复可信边界里）。③ **续跑/重开判据全部归 kernel**：每完成一个波次落 `checkpoint.Snapshot`（Done 记完成节点），恢复用 `checkpoint.BuildPlan` 算可信完成集；「已完成但依赖不满足」的节点自动进入 Run——节点重跑走 `Reopen`（从 Done 移除指定节点）+ BuildPlan 重算，级联由 kernel 的依赖可信边界给出，本仓不写第二套。已终结的运行 kernel 不自动重开，`Reopen` / `Rerun` 是宿主的**显式**动作。④ **跨副本陈旧结果拒绝**：同 runID 的并发提交由 `checkpoint.StoreCAS` 单调判据裁决（后到的陈旧结果拿 `ErrStaleSeq`，不覆盖新进度）；接管重跑不重复施加副作用的前提仍是宿主声明 `pipeline.Tool.IdempotencyKey`（ADR-0005），本仓不新造租约。⑤ **节点类别**：Agent（步骤内跑 agentloop / Session）、Script、External Executor、Human Gate、SubWorkflow；失败策略 abort/skip、重试次数由节点显式声明（默认一次、abort）。⑥ **变量传递是类型化引用**：`Binding{From{Node,Field}, Type, Optional}`，类型不符或必需引用缺失即节点失败，不隐式转换。⑦ **人工闸**：Gate 首次执行提交 `waiting_approval` 快照并释放执行资源；决策经 `Resume(runID, token, approved, decision)` 落库续跑，令牌与挂起时的尝试号绑定（陈旧/重复决策 fail-closed）；子流程内的闸由父级 Resume 转发。⑧ **事件**按 ADR-0011 用 snake_case `workflow_*` 族，run 身份走载荷键 `run_id`；Joint 形态事件随快照单事务落库（ADR-0008）。⑨ **工具副作用不绕闸**：Agent 节点经 agentloop 的 `pipeline` 施加面；换执行模型不换闸。 |
| **后果** | ① README 分层中「Pipeline」一词归位：工具面仍是 `pipeline` 包，执行模型是 `workflow` 包——同名两义被结构性消除；② 主 module 增加 `oekit/workflow` 依赖（矩阵内仓，tier 5 装配层的依赖宇宙），判据面不增；③ `preset.Workflow` 仍是「语言步骤顺序调用」的轻形态，真正的定步骨架由 `workflow` 包提供，`examples/workflow` 升级为真实执行器样例；④ 新增包按纪律登记 `api-lifecycle.yaml`（Experimental）；⑤ Human Gate 只是执行器的挂起/恢复接缝，审批中心、可视化编辑器、模板市场仍是宿主职责（与 #84 的 R-05 共用恢复语义，不在本 ADR 重建）；⑥ 节点图变更（新增节点）会让已终结运行被 kernel 判 `complete_with_pending` 阻断，宿主必须显式 `Rerun`——这是「终态不自动重开」的直接推论，不是缺陷。 |
| **依据** | runtime#80（条件立项已满足）；ADR-0010（两模型分立、力学组合规则）；ADR-0002（判据不另写一套）；ADR-0005（跨副本不重复施加靠业务幂等键）；ADR-0008（事件与快照同生共死）；ADR-0011（事件命名法）；kernel `checkpoint.BuildPlan` / `StoreCAS` / `contract.ClassifyStatus`；`oekit/workflow` 四流文档；本仓用例：golden plan（`workflow/graph_test.go`）、条件/并行/子流程/失败策略/变量/重跑级联/挂起恢复/重启恢复（`workflow/engine_test.go`）、真 PG 双副本陈旧结果拒绝（`workflow/pg_test.go`）。 |

&gt; **一句话结论**：定步执行器以 `workflow` 包落地——图决定下一步，力学组合 `oekit/workflow`，续跑/重开/陈旧拒绝全用 kernel 判据；`pipeline` 仍是工具副作用闸，两义不再同名。

---

## 为什么级联重跑不另写判据

kernel 当前版本没有 `Reopen` / `BuildPlanWithOptions`。硬造一个「依赖闭包重算」的函数，等于在装配层复制 kernel 的可信边界判据（AGENTS.md 红线）。本包的做法是把「重开哪些节点」压缩成**一个纯数据动作**：

1. 从快照 Done 里移除宿主点名的节点；
2. 调用 `checkpoint.BuildPlan(graph, snapshot)`；
3. BuildPlan 判「某步已完成但前驱不满足」⇒ 该步不可信 ⇒ 进入 Run 集合——它的下游同样不可信，级联自动成立。

这样级联的判据本体仍只有一份（kernel 的 `computeSatisfied` / `topoRun`），本包只决定「从 Done 移除谁」这个宿主语义。golden 用例把「同一图 + 同一快照 ⇒ 逐字相同的计划」钉住。

## 波次与提交粒度

- 依赖图的拓扑层被投影成「波次」；同波节点互不依赖 ⇒ `ParallelFlow` 并发；波次之间 `PipeFlow` 串行。
- 波次结束**一次提交**：并行节点不各自抢快照序号，崩溃窗口最多重做一个波次。粒度取舍与 kernel `checkpoint.Snapshot` 的「每完成一个步骤落一次」允许宿主按副作用代价选择；本包选择波次级，理由是并行度与写放大之间的平衡。
- 含人工闸的波次退化为顺序执行：挂起是控制流停止点，让并行兄弟被连带取消会白白丢弃已完成的工作。

## 为什么没有在本包引入租约

租约是 cluster 的**任务所有权**判据（kernel `taskboard`：认领 / 续期 / 接管代次）。workflow 的跨副本问题分两层，各有既有判据：

1. **写冲突（陈旧结果覆盖新进度）** ⇒ `checkpoint.StoreCAS` 的单调判据（条件更新，影响行数为 0 即 `ErrStaleSeq`）。本包不另造租约，因为「谁是权威进度」已经由存储侧序号唯一裁决。
2. **接管重跑不重复施加副作用** ⇒ `pipeline` 的业务幂等键（ADR-0005）。workflow 步骤内的工具调用仍走同一条施加面。

若宿主需要「同一 run 集群内只有一个副本执行」的强形态，那是调度层的问题：把 run 投进 cluster 的 worker 池（taskboard 认领）即可，workflow 只要求同一 runID 的写者遵守 StoreCAS 判据。本包不把调度形态焊进执行器。

如实说明边界：没有宿主串行化时，StoreCAS 只能拒绝**序号不更大**的陈旧结果。两个执行者从同一快照起跑、各自推进序号时，较高序号会被接受——已完成的工作可能被重做（副作用不会重复施加，工具闸仍在），这是「不新造租约」的代价。需要强互斥的场景用 taskboard 认领，而不是让执行器再发明一套锁。

## 人工闸的令牌与崩溃窗口

- 令牌 = `节点ID#尝试号`。重跑/再次挂起时尝试号递增 ⇒ 旧令牌自然失效（陈旧决策不能放行新挂起）。
- 决策映射 `OnDecision` 要求**幂等**：映射成功但快照提交前进程退出时，同一令牌的重试会再调一次（决策没有落库就不算收下）。副作用式映射用决策载荷里的业务幂等键自保。
- 子流程内的闸：父快照记 `pending_target`（子 Run ID）与子令牌；父 `Resume` 转发。若子流程已经消费了决策（父快照未提交的崩溃窗口），父级按子流程**现状**续上（`Run` 跳过已完成节点、跑到下一道闸或收口），不把已消费的决策重复施加，也不把运行误判为失败。

## 不做什么（拒收面）

- **不**在本仓实现流程引擎（Pipe/Parallel/Async/Switch 归 `oekit/workflow`）；
- **不**实现第二套状态词表（状态取 `contract`，终态分类取 `contract.ClassifyStatus`）；
- **不**在装配层实现依赖可信边界（`BuildPlan` 单源）；
- **不**自动重开已终结的运行（显式 `Reopen`/`Rerun`）；
- **不**把 `pipeline` 包改名或塞入执行语义（工具闸与执行模型是两个面）；
- **不**建设可视化编辑器 / 审批中心 / 模板市场（宿主职责）。
---

## 后续（2026-12-06，runtime#84）

Gate 的输入摘要绑定、决策时限、`ReturnTo`，以及集群形态「挂起 ≠ 完成」的
修复与 `Cluster.Approve` 入口，见 [ADR-0015](https://github.com/yi-nology/goagent-runtime/blob/main/docs/adr/ADR-0015-Human-Gate持久化挂起与集群恢复.md)。

