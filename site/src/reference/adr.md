---
title: 决策记录（ADR）
---

# 决策记录（ADR）

::: warning 本页由 `site/scripts/gen_reference_pages.mjs` 从仓内 `docs/adr/` 生成，勿手改
决策记录是**设计推导与取舍**的真相源；README 只留结论，推导一律在仓内 ADR。
:::

| 编号 | 决策 | 一句话结论 | 状态 |
|---|---|---|---|
| [ADR-0001](/goagent-runtime/adr/ADR-0001-独立成仓.html) | 独立成仓 | 装配层独立成仓——内核的门禁核心是「内核包不拖存储驱动」，把驱动装进内核就是给那条判据开口子。 | 已采纳（Accepted） |
| [ADR-0002](/goagent-runtime/adr/ADR-0002-判据不另写一套.html) | 判据不另写一套 | 判据归 kernel，本仓只接线——装配层最容易腐化成「顺手把判据也实现一遍」的第二个内核。 | 已采纳（Accepted） |
| [ADR-0003](/goagent-runtime/adr/ADR-0003-模型接缝只有-chat-Model.html) | 模型接缝只有 chat.Model | 模型接缝只有 `chat.Model` 一个窄接口——供应商中立是接缝纪律，不是偏好。 | 已采纳（Accepted） |
| [ADR-0004](/goagent-runtime/adr/ADR-0004-恢复不完整历史要报错不猜.html) | 恢复不完整历史要报错不猜 | 历史不完整是异常不是状态——恢复出来的历史要么完整要么没有这一段，中间态 fail-closed 报错，不猜。 | 已采纳（Accepted） |
| [ADR-0005](/goagent-runtime/adr/ADR-0005-cluster-不重复施加靠业务幂等键.html) | cluster 的不重复施加靠业务幂等键 | 「接管不重复施加副作用」的前提是宿主声明业务幂等键——这是结构性保证，不靠模型复述同一个 ID。 | 已采纳（Accepted） |
| [ADR-0006](/goagent-runtime/adr/ADR-0006-容器后端是参考实现.html) | 容器后端是参考实现 | 容器后端是参考实现——宿主抄它不 import 它，部署形态不焊进依赖面。 | 已采纳（Accepted） |
| [ADR-0007](/goagent-runtime/adr/ADR-0007-驱动绑定归绑定包.html) | 驱动绑定归绑定包 | 驱动绑定归绑定包——判据面（`storage`）零驱动边，绑定面（`storage/sqlitestore`）才带驱动，宿主按面 import。 | 已采纳（Accepted） |
| [ADR-0008](/goagent-runtime/adr/ADR-0008-事件与快照同生共死.html) | 事件与快照同生共死 | 事件与快照同生共死——两脸同库时单事务联合提交，孤儿事件与终态丢失两个窗口结构闭合。 | 已采纳（Accepted） |
| [ADR-0009](/goagent-runtime/adr/ADR-0009-流式接缝走-push-回调加框架归并器.html) | 流式接缝走 push 回调 + 框架归并器 | 流式接缝走 push 回调 + 框架归并器——宿主只产片段，归并规则归框架一份，增量是观测面不进状态面。 | 已采纳（Accepted） |
| [ADR-0010](/goagent-runtime/adr/ADR-0010-执行接口两模型分立共享语义不成模型.html) | 执行接口两模型分立，共享语义不成模型 | 执行接口两模型分立——Loop 与 Pipeline 不压成一个执行模型，共享的是 Run/Step/Checkpoint/Event/Cancellation 语义与读面；流程力学组合 `oekit/workflow`、拓扑守卫组合 `agent/dispatch`，本仓不自造引擎。 | 已采纳（Accepted） |
| [ADR-0011](/goagent-runtime/adr/ADR-0011-事件命名法与-trace-身份面裁决.html) | 事件命名法与 Trace 身份面裁决 | 事件命名法 snake_case 为法、`agent.*` 冻结不扩张、run 身份走载荷键不新造事件族、worker 身份留在任务板——trace 投影是词表的唯一合成点，不建第三份词表。 | 已采纳（Accepted） |
| [ADR-0014](/goagent-runtime/adr/ADR-0014-定步执行器装配与workflow命名裁决.html) | 定步执行器装配与 `workflow` 命名裁决 | 定步执行器以 `workflow` 包落地——图决定下一步，力学组合 `oekit/workflow`，续跑/重开/陈旧拒绝全用 kernel 判据；`pipeline` 仍是工具副作用闸，两义不再同名。 | 已采纳（Accepted） |
| [ADR-0015](/goagent-runtime/adr/ADR-0015-Human-Gate持久化挂起与集群恢复.html) | Human Gate 持久化挂起与集群恢复 | 挂起等审批不是完成——工作流 Gate 增加输入摘要绑定、决策时限与退回指定节点；集群把 waiting 会话归还任务并按 checkpoint 状态跳过认领，`Cluster.Approve` 走「认领 → Loop.Approve → 同事务收场」，与单机同一条判据。 | 已采纳（Accepted） |
| [ADR-0016](/goagent-runtime/adr/ADR-0016-Workspace生命周期装配与多副本归属.html) | Workspace 生命周期装配与多副本归属 | 工作空间是会话驻留面之上的资源装配——五类作用域各有显式判据，Prepare 按环境指纹幂等复用、Attach 校验归属与代次，快照产出 kernel 修订/清单，多副本靠「存储版本 + 记录代次」CAS 与租约保证同一工作区只有一个写者。 | 已采纳（Accepted） |
| [ADR-0017](/goagent-runtime/adr/ADR-0017-会话控制面装配与安全点收敛.html) | 会话控制面装配与安全点收敛 | 会话控制面把 K-02 指令接到「持久化 + 双条件 CAS + 安全点消费」上——暂停是控制面事实（checkpoint 留 running 安全点），取消封口，Steer/Queue 用快照消费集合保恰一次，集群暂停任务归还而不完成、Resume 不重复追加输入。 | 已采纳（Accepted） |
| [ADR-0018](/goagent-runtime/adr/ADR-0018-Agent-Execution-Profile契约与装配.html) | Agent Execution Profile 契约与装配 | Execution Profile 是版本化声明面——工作区/权限/凭证引用/预算/输出契约/能力要求进 Profile，Go 函数值仍归宿主；能力匹配读 K-05，输出契约在终答面判 failed，一份 `Settings` 喂给 Runtime/SessionOptions/Cluster/Remote。 | 已采纳（Accepted） |
| [ADR-0019](/goagent-runtime/adr/ADR-0019-执行机能力声明与拉取式匹配.html) | 执行机能力声明与拉取式匹配 | 执行机能力从自由标签升级为 K-05 类型化声明——调度侧用 `runner.Select` 做确定性可行选择，拉取侧用 `runner.Match` 过滤接单，失联接管前由宿主对账闸决定是否接管；taskboard 与租约判据不变。 | 已采纳（Accepted） |
| [ADR-0020](/goagent-runtime/adr/ADR-0020-kernel契约面清单随包面扩张修订.html) | kernel 契约面清单随包面扩张修订 | 契约面是封闭集合但不是死名单——随 kernel 包面扩张修订、由脚本双向对账；红线始终是「不发明第二套判据」。 | 已采纳（Accepted） |
| [ADR-0021](/goagent-runtime/adr/ADR-0021-中立消息面归agent仓与chat别名接缝层.html) | 中立消息面归 agent 仓与 chat 别名接缝层 | 模型接缝只有 `chat.Model` 不变——中立**数据面**归 `agent/msg`（本仓 chat 退为别名接缝层），Usage 四重身以 canonical 止血，compact / acpx / agentrun 域形状保留对译。 | 已采纳 |

> 仓内索引：https://github.com/yi-nology/goagent-runtime/blob/main/docs/adr/README.md（新增 ADR 的流程写在那里）。
