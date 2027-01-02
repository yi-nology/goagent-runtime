// Package workflow —— 定步流程执行器的**装配层**（Pipeline 执行模型落地）。
//
// # 它是什么 / 不是什么
//
// ADR-0010 把执行接口分成两种模型，判据是**谁决定下一步**：模型决定 =
// Loop（agentloop），依赖图决定 = Workflow（本包，即 ADR-0010 里的
// Pipeline 执行模型）。本包只做「身份 + 生命周期 + 持久化 + 变量 + 组合」
// 这一层；控制流力学组合家族已有的 github.com/oekit/core/workflow（Pipe /
// Parallel / Async / Switch 四模式），不在本仓实现第二套流程引擎
// （AGENTS.md 红线）。
//
// 判据全部来自 goagent-kernel：
//
//   - 版本身份：sop.Version（Definition / Version / Digest）——运行快照绑定，
//     换图或同名版本内容变化一律 ErrVersionMismatch，在跑实例按原版本恢复；
//
//   - 续跑 / 依赖可信边界 / 已终结不自动重开：checkpoint.BuildPlan；
//
//   - 产物失效（可选 ArtifactBinder）：Rerun 前用 sop.Invalidate 按产物摘要
//     级联失效——上游产物被覆盖则下游重跑、未受影响的并行分支保留；无记录
//     时 fail-closed（无法判定就重跑，不静默放行）；
//
//   - 人工闸工作区策略（可选 GateWorkspace）：挂起快照提交后 Suspend、
//     决策落地前 Reattach——宿主按 R-03 的 workspace 作用域/代次决定
//     挂起期释放还是保留、恢复时重建还是拿回；失败 fail-closed 且可重试；
//
//   - 快照存储与跨进程单调：checkpoint.StoreCAS（Committer 管「抢序号 →
//     落库 → 失败回滚」的顺序）；
//
//   - 状态词表与终态分类：contract（本包不自造状态词）；
//
//   - 事件：kernel eventbus 的事件面（本包只定义自己的事件类型常量，
//     命名法遵循 ADR-0011：snake_case、`agent.*` 不再扩张）；
//
//   - 工具副作用：仍走 pipeline 的幂等闸——换执行模型不换闸。
//
// # 图模型
//
// 一个 Graph 由若干 Node 组成，依赖边决定执行顺序与恢复可信边界：
//
//		extract ─┬─> check_a ─┐
//		         └─> check_b ─┴─> join ─> summary
//
//	  - **Agent**：步骤内跑 `agentloop` / `runtime.Session`（模型自主的节点）；
//	  - **Script / External**：宿主注入的 Go 函数（纯函数、外部执行器都行）；
//	  - **Human Gate**：提交挂起快照后释放执行资源，`Resume` 落决策续跑；
//	  - **SubWorkflow**：节点内跑另一张图（父图的节点是子图的 Run）。
//
// 依赖声明有两种写法，**引用即依赖**：`DependsOn` 显式列出前驱，节点的
// `Inputs` 里引用 `{Node, Field}` 会自动把被引用节点并入前驱集合——变量
// 传递与执行顺序由同一份依赖表表达，不会出现「读了上游却没声明依赖」。
//
// # 变量传递（类型化引用）
//
// 节点输出是命名值集合（Values），下游通过 Binding 引用：
//
//	Node{Inputs: map[string]Binding{
//	    "qty": workflow.BindTyped("extract", "qty", workflow.TypeNumber),
//	}}
//
// 运行时按 Binding 的类型校验（类型不符 = 节点失败，不隐式转换）；引用
// 缺失且未声明 Optional 同样判节点失败。输出与输入都随快照落库，恢复后
// 读出的值逐字相同（Value 的 JSON 形态固定为 {"type":...,"value":...}）。
//
// # 恢复与重跑
//
// 每完成一个「波次」落一次快照（Done 记录已完成节点）。崩溃/重启后用同一
// runID 再 `Run` 即续跑：BuildPlan 按依赖算可信完成集，不可信的完成记录
// （依赖没满足）一律重跑——**多跑可恢复，重复副作用往往不可**。
//
// 显式重跑走 `Reopen` / `Rerun`：把指定节点从 Done 移除，再让 BuildPlan
// 重算。级联不需要另写判据：被移除节点的下游因为「有依赖却失序」自动进入
// Run 集合，这就是 kernel 的依赖可信边界。已终结的运行内核**不自动重开**，
// 所以重开必须是宿主的显式动作——本包不替宿主做这个决定。
//
// # 人工闸
//
// Gate 节点的第一次执行提交 `waiting_approval` 快照并返回（PendingNode /
// PendingToken）。宿主收集决策后调用 `Resume(runID, token, approved,
// decision)`；令牌与挂起时的尝试号绑定，陈旧决策/重复决策一律拒绝。
// 子流程内的人工闸由父级 Resume 转发，宿主不需要知道内部 runID。
//
// 三个决策出口：
//
//   - 批准/拒绝：`Resume(...)`；拒绝按节点 ErrorPolicy 处置（abort/skip）；
//   - 退回：`ReturnTo(runID, token, targetNode, decision)`——把 target 移出
//     完成集并按 kernel 的依赖可信边界重算，target 及其下游级联重跑（闸在
//     退回路径上会再次挂起，拿到新令牌）；
//   - 超时：Gate.Timeout > 0 时挂起带决策时限；Run/Resume 入口物化为
//     `contract.StatusExpired` + 运行 failed（ErrGateExpired），显式 Rerun
//     才会再次挂起。Status 只读地报告 Expired。
//
// 审批绑定输入版本：挂起时记录节点输入的 SHA-256 摘要；批准时重算并比对，
// 输入在挂起期间变了就拒绝（ErrGateInputChanged），要求重新审批或显式
// 拒绝/退回。`Gate.NoInputBinding` 可关闭。
//
// # 并发与快照
//
// 同一波次里互不依赖的节点并行执行（core/workflow 的 ParallelFlow）；
// 波次之间串行（PipeFlow）。并行节点各自的输出先收在本次执行的局部状态，
// 波次结束后**一次提交**——快照序号不因并行度而竞争，崩溃窗口最多重做
// 一个波次（粒度取舍见 checkpoint 包文档）。
//
// 引擎可复用、可并发执行不同 runID；同一 runID 的并发提交由 kernel 的
// StoreCAS 单调判据裁决：后到的陈旧结果拿到 ErrStaleSeq，不会覆盖新进度。
//
// **同一 runID 的并发入口（Run / Resume / ReturnTo）默认不串行化**：
// 本包不替宿主做这个裁决——三个入口各自 loadState 出一份状态，并发跑会让
// 同一次运行的推进互相覆盖（先提交者说了算，后来的推进被当作陈旧丢掉）。
// 状态**字段**的访问由 mu 保护（state.go 的并发规则：声明与实现必须一致），
// 但**跨入口的逻辑串行化**不是锁能兜的。
//
// 安全默认装配是 @@RunOwner@@（ownership.go，runtime#172）：入口前先按
// runID 认领租约（kernel taskboard 判据单源），持有期间独占、收场释放；
// 拿不到所有权返回 @@ErrRunTaken@@（等待语义可配），持有者崩溃后租约到期
// 他人可接管，陈旧提交仍被 StoreCAS 拒绝。cluster 的任务板认领是同一判据
// 的分布式形态。宿主显式绕过装配（直接用 Engine）时仍须自证串行化——
// 判据穿透可用（@@RunOwner.Engine@@ 给出底座）；所有权闸的任务板必须独用
// （不得与 cluster 派发板共用），详见 ownership.go 的边界说明。
//
// # 副作用边界（换执行模型不换闸）
//
// 本包**不提供**工具调用的执行体，也不提供绕开副作用闸的路径：需要施加
// 副作用的步骤做成 Agent 节点（步骤内跑 agentloop，工具调用走 `pipeline`
// 的幂等闸），或在 Script / External 执行体里显式调用
// `pipeline.Pipeline.Execute`。跨副本接管不重复施加的前提仍是宿主声明
// 业务幂等键（ADR-0005）——本包不新造租约判据。
//
// 生命周期: Experimental（随 runtime#80 引入；ADR-0014/ADR-0015）
package workflow
