---
title: ADR-0021 · 中立消息面归 agent 仓与 chat 别名接缝层
description: 模型接缝只有 `chat.Model` 不变——中立**数据面**归 `agent/msg`（本仓 chat 退为别名接缝层），Usage 四重身以 canonical 止血，compact / acpx / agentrun 域形状保留对译。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳 |
| **日期** | 2026-12-10（agent#193 大档裁决落地；修订 ADR-0003 / ADR-0009 的**类型面归属**，两者的接缝判据不变） |
| **背景** | ADR-0003 把「模型接缝只有 chat.Model」定在本仓 chat 包——**接口与数据类型同屋**。此后家族里同一语义形状长出多份：`chat.Message`（本仓）、`textx/compact.Message`（token 估算输入模型）、`agentrun.Usage` / `acpx.Usage` / `externalharness.Usage` 三份 Usage 各自演进（Cached/Reasoning 字段有无已在分叉，实测 file:line 见 agent#193）。agent#193 提议中立类型面归 agent 仓、本仓 ADR-0003/0009 需随之修订；上轮巡检按「先议后动」升级用户裁决，**用户选定大档**（Message+Usage 全套入 agent 仓）。 |
| **决策** | ① **接缝判据不变**：`chat.Model` 仍是本仓唯一模型窄接口（ADR-0003 的「窄接口 + 供应商中立」纪律一字不动，ChatRequest/Model 留守本包；**ChatResponse 的形状随归并器出口迁为 `msg.Response`**——`DeltaAggregator.Response()` 必须返回数据面类型而 agent 仓不能反向 import 本仓，故 `chat.ChatResponse` 别名之，49 处既有消费零改动）。② **中立数据面迁 agent 仓**：Message / ToolCall / ToolSpec / Delta / ToolCallFragment / Usage / Response / DeltaAggregator 及 Role、DeltaKind 词表迁 `oagentkit/agent` 新包 `agent/msg`（数据面词表与 ADR-0011 冻结的**事件词表**分立——事件词表仍冻结在 agentloop，本决策不触碰）。③ **本仓 chat 退为别名接缝层**：`type Message = msg.Message` 等类型别名——既有 17 个消费文件零改动，chat 从「定义处」变为「接缝适配 + 别名」。④ **ADR-0009 归并器随之迁移**：DeltaAggregator 是数据面算法（按 Index 归组 + usage 累加），随类型迁 agent/msg；push 回调路线、「归并规则一份」、「增量是观测面不进状态面」三条判据全部不变。⑤ **域形状保留、边界写死**：`textx/compact.Message` 是 tier0 仓的 token 估算输入模型（字段刻意最小 Text/ArgsJSON），**不迁**（tier0 不得依赖 tier2），对译发生在消费方；`acpx.Usage` 带 CostUSD、`externalharness.Usage` 用 int64、`agentrun.Usage` 带 FinishReason/DurationMS——域形状各自保留，跨面消费时对译到 `msg.Usage`（canonical 含 CachedTokens/ReasoningTokens，止住口径分叉）。 |
| **后果** | 本仓 chat 的导出面**名字不变**（别名即同名导出，apidiff additive）；`agent/msg` 成为家族 Message/Usage 面的单源，新宿主可直接 import 或经 chat 别名；四份 Usage 的 Cached/Reasoning 分叉以 canonical 止血（agentrun/acpx/externalh 经对译函数接入，不破坏各自既有消费方）；本仓 stream.go 归并器实现删除（别名接住），契约测试单源迁 agent/msg。 |
| **依据** | agent#193 四重身实测（`chat/chat.go:29-111`、`chat/stream.go:29-140`、`agent/agentrun/agentrun.go:181`、`tools/acpx/acpx.go:173`、`runtime externalharness/usage.go:4`、`textx/compact/compact.go:120`）；用户大档裁决（2026-12-10）；tier 约束实测（tools AGENTS「只允许依赖 tier ≤ 2」⇒ tools 可 import agent；textx tier0 ⇒ compact 不迁）；ADR-0003（接缝窄接口）、ADR-0009（归并规则一份）、ADR-0011（事件词表冻结——本决策不触碰）。 |

&gt; **一句话结论**：模型接缝只有 `chat.Model` 不变——中立**数据面**归 `agent/msg`（本仓 chat 退为别名接缝层），Usage 四重身以 canonical 止血，compact / acpx / agentrun 域形状保留对译。

## 正文推导

### 为什么接口与类型必须分家

ADR-0003 当时把接口和类型一起放进 chat 是对的：接缝刚立时，类型跟着接口走
最省事。但类型面一旦被序列化进 checkpoint 快照、被 trace 聚合、被 bridge
多仓消费，它就不再是「本仓接缝的私产」——它是**家族交换格式**。交换格式
住在装配层的后果已经实测：同一语义形状四份，各自加字段（Cached/Reasoning
有无、int/int64、CostUSD 归谁）没有共同裁决点，分叉只增不减。

### 为什么是 agent/msg 而不是别处

- **不能是 kernel**：Message 是模型交换面，kernel 纪律「内核不调 LLM」；
- **不能是 textx**：tier0 零依赖仓承载不了 DeltaAggregator 的消费面，
  且 textx 的 compact.Message 是**估算输入模型**（字段刻意最小），与
  交换格式是两种关切；
- **agent 仓是执行语义的家**（ADR-0011 的词表对照、agent#174 的入口
  对照都以 agent 为锚），且 tools（tier2）可依赖它、runtime 已依赖它——
  消费面全通。

### 别名而不是转换

`type Message = msg.Message`（别名）让 17 个消费文件、checkpoint 快照
形态、bridge 适配器**零改动**——别名是同一类型，不是新类型。转换函数
（func From(msg.Message) chat.Message）会制造「两个类型 + 一层映射」，
恰恰是本 ADR 要消灭的东西。域形状（acpx/externalh/agentrun 的 Usage）
因为字段语义真的不同（成本、int64、耗时），用**对译函数**而不是别名——
那三份不是分叉，是域关切，canonical 只收 token 计量面。

### 不做什么

- 不动 `chat.Model` 的方法签名（ADR-0003 接缝判据）；
- 不动事件词表（ADR-0011 冻结面——msg 包的 Role/DeltaKind 是**传输词**，
  与事件词表分立）；
- 不迁 compact.Message（tier0 约束 + 估算模型是另一种关切）；
- 不改 push 回调路线与「增量是观测面」（ADR-0009 判据）。

