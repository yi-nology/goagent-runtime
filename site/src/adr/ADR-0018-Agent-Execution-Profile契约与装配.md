---
title: ADR-0018 · Agent Execution Profile 契约与装配
description: Execution Profile 是版本化声明面——工作区/权限/凭证引用/预算/输出契约/能力要求进 Profile，Go 函数值仍归宿主；能力匹配读 K-05，输出契约在终答面判 failed，一份 `Settings` 喂给 Runtime/SessionOptions/Cluster/Remote。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳（Accepted） |
| **日期** | 2026-12-07（runtime#85） |
| **背景** | Runtime / Cluster / Remote / SessionOptions 四套配置面各写一遍 Model/Tools/System/Budget/Observer/ApprovalGate，字段名与默认值各一份；执行器类型、凭证引用、权限/网络策略、输出 schema、能力要求无处表达。K-05（kernel `runner`）已给出执行体能力声明与确定性匹配，K-04 给出 Workspace 引用，K-02 给出控制指令能力；缺的是一份宿主可声明、四种部署形态共用的 Profile 与解析/装配接口。 |
| **决策** | ① **Profile 是声明面，不是函数值容器**：镜像/工作区/权限/凭证引用/预算/输出契约/能力要求进 Profile；Model/Tools/Observer/ApprovalGate 等 Go 函数值仍由宿主注入——它们不是可序列化声明。② **版本化 + 严格解析**：`version` 只支持 `1`（未知版本拒收）；JSON 用 `DisallowUnknownFields`，多余内容/未知字段/缺必填一律拒绝。YAML→JSON 由宿主完成，本仓不引入 YAML 依赖。③ **工作区/权限自洽**：作用域复用 `workspace.Scope` 词表，路径声明用 kernel `worktree` 自检（绝对路径/`..`/只读可写重叠）；shared-readonly 必须只读且无可写区，isolated-writable 必须读写且有可写区；`permissions.filesystem` 必须与 `workspace.access` 一致；allowlist 必须有规则，非 allowlist 不得带规则。④ **能力匹配复用 K-05**：`Binding.Resolve` 把 Required/Commands/MinIsolation 交给 `runner.Match`，缺能力/隔离不足/配额不足/亲和冲突四类原因原样带回（`ErrCapabilityMismatch` 包装）；Optional 只声明意图，不参与拒绝。⑤ **凭证只引用**：Profile 只有 `CredentialRef`；`CredentialResolver` 在 Resolve 时解析成环境变量项，只放进 `Settings.CredentialEnv`（含明文、仅供注入），不写回 Profile、不进错误文案。⑥ **输出契约在终答面校验**：`Output.SchemaRef` 由宿主 `SchemaResolver` 解析成 `Validator`；`Settings.OutputValidator()` 直接接 agentloop 的终答校验——不合规结果按 `failed` 收场（`Final` 不当作成功答案），不新增第二套结果状态。⑦ **预算诚实映射**：`MaxRounds`/`MaxToolCalls` 直接落 `roundguard.Budget`；`MaxDuration`/`MaxTokens` 没有对应运行判据，作为 `Settings.Limits` 交给宿主执行，本包不假装兜住。⑧ **一份 Settings 喂四种配置面**：Runtime/SessionOptions/Cluster/Remote 各自新增 additive 的 `OutputValidator`（nil = 不校验），预算用既有 `Budget` 字段；Profile 不替代四种配置，`Settings` 是它们共同的已解析输入。⑨ **不做 Profile 管理/角色市场/UI/RBAC**，也不定义业务能力/网络规则内容。 |
| **后果** | ① 宿主只维护一份 Profile 声明，四种部署形态消费同一份 `Settings`（预算/输出校验/工作区声明/凭证引用一致）；② 非法 Profile 在装配期 fail-closed（未知字段/版本/缺必填/作用域冲突/网络规则冲突）；③ 缺必需能力有可判原因（K-05 的 MismatchKind），不静默降级；④ 输出不符合 schema 时结果落 `failed`，不会被报告成成功；⑤ 凭证解析值只出现在 `Settings.CredentialEnv`，Profile/错误文案不带明文；⑥ 既有四套配置调用方零破坏（只加可选字段）；⑦ `MaxDuration`/`MaxTokens` 仍要宿主在模型/工具边界执行——Profile 只声明；⑧ 网络 allowlist 是声明，强制归执行后端/宿主，本包不提供假的强制面；⑨ 执行体选择/调度不在本包（`runner.Select` / 远程调度是调度面）；⑩ external-harness/pipeline 类型仍是声明，真正的执行适配器由宿主/独立 bridge 提供。 |
| **依据** | runtime#85；kernel K-05（`runner.Descriptor/Requirements/Match`，ADR-0016）；K-04（`artifact.WorkspaceRef`）；K-02（`controlplane.CommandSupport`）；`workspace.Scope`/`worktree`（作用域与路径判据）；`agentloop.Config.OutputValidator`（终答契约）；用例：`profile/profile_test.go`（严格解析/校验矩阵、K-05 能力拒绝原因、凭证不泄露、输出校验、四形态同 Settings + Runtime 真实消费）。 |

&gt; **一句话结论**：Execution Profile 是版本化声明面——工作区/权限/凭证引用/预算/输出契约/能力要求进 Profile，Go 函数值仍归宿主；能力匹配读 K-05，输出契约在终答面判 failed，一份 `Settings` 喂给 Runtime/SessionOptions/Cluster/Remote。

---

## 为什么 Profile 不装 Model/Tools

`Model` 是接口，`Tools` 是带闭包的结构，`Observer`/`ApprovalGate` 是函数。把它们塞进 Profile 会让「声明」变成「代码」，无法序列化、无法版本化、无法跨进程传输；而且它们的生命周期属于宿主装配，不属于角色声明。Profile 只描述**执行体需要什么**，宿主负责**给出什么**。

## 为什么用严格 JSON 而不是宽松映射

Profile 是装配输入：未知字段通常意味着宿主拼错了字段名（例如 `max_round` 少了 `s`），宽松解析会把拼写错误静默成「未声明」，于是预算不受限、能力不校验。`DisallowUnknownFields` + 未知版本拒收把这类错误前移到装配期。YAML 是宿主展示层，转 JSON 是宿主的事——本仓不因为「配置通常写 YAML」就引入 YAML 依赖。

## 为什么工作区与权限要互相对账

`workspace.access=read-only` 而 `permissions.filesystem=read-write` 是自相矛盾的声明：一边说只读，一边说可写。两份声明同时存在时必须一致，否则执行体按哪一份执行都可能是错的。作用域规则同理：shared-readonly 声明可写区、isolated-writable 没有可写区，都不是「配置灵活」，是声明自相矛盾。路径自检复用 `worktree`，不在本包重写一份前缀/后缀匹配。

## 为什么能力匹配读 K-05

缺能力、隔离不足、配额不足、亲和冲突的判据已经在 `runner.Match` 里；本包再写一份 map 子集判定必然漂移。Profile 的 `Capabilities.Required` 与 `Commands` 直接进 `runner.Requirements`，拒绝原因用 K-05 的 `MismatchKind` 原样带回——宿主能按类别决定换执行体、加配额还是改亲和。

## 为什么输出校验在终答面

结构化输出的失败形态是「模型给了内容，但内容不合契约」。如果在工具/回合层校验，会把中间过程也当成终答；如果在宿主侧校验，宿主可能忘记把结果改回 failed。`agentloop.Config.OutputValidator` 只在**本轮没有工具调用**的终答上调用；失败即提交 failed 快照并上抛错误。这样「不合规」不会以 succeeded 的形式进入结果面。

## 为什么预算只映射能兑现的两项

`roundguard.Budget` 有回合数与工具调用数两个判据；墙钟与 Token 没有对应的运行判据（墙钟靠 context/宿主，Token 靠供应商计量）。把 `MaxDuration`/`MaxTokens` 硬塞进 roundguard 会制造「声明了但没人执行」的假象。本包把它们留在 `Settings.Limits`，明确写「宿主执行」——声明与执行分开，比假装兜住诚实。

## 不做什么（拒收面）

- **不**管理 Profile（存储/版本库/角色市场/UI 归宿主）；
- **不**定义业务能力词表与网络规则内容；
- **不**注入 Model/Tools/Observer/ApprovalGate（函数值归宿主）；
- **不**实现 Schema 校验器（`SchemaResolver` 由宿主给）；
- **不**做执行体选择/调度（`runner.Select`/远程调度是调度面）；
- **不**把网络 allowlist 说成已强制（强制归执行后端/宿主）；
- **不**让 external-harness/pipeline 类型自动变出执行适配器（独立 bridge/宿主负责）。
