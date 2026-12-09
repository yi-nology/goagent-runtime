# Workflow / Harness 滚动升级兼容矩阵

> 面向宿主与维护者：**换版本之后，在跑的实例会怎样**。
> 矩阵每一格都指向仓内真实存在的测试函数——由 `scripts/check-upgrade-matrix.sh`
> 逐条核对（指针缺失、用例被删或改名 ⇒ 判红）。矩阵的价值全在指针上：没有
> 判据的格只能显式写「未支持」并说明原因，**不许留空**。

## 1. 范围与版本身份

### 1.1 覆盖的三个面

| 面 | 包 | 升级面是什么 |
|---|---|---|
| 定步流程 | `workflow` | 运行快照的版本身份 + 人工闸的挂起 / 恢复 / 退回 |
| 外部 Harness | `externalharness` | CLI 事件协议的解析与结果三轴（partial / 缺失面） |
| 事件消费 | `trace` | workflow 事件族与 Harness 事件的投影 |

不在本矩阵范围（各有自己的持久化契约，不与 workflow 的版本身份混谈）：
集群审批面（`cluster` 包的 `Cluster.Approve` 走的是 agentloop 的会话快照与
callID 锚点，不是 workflow 的版本绑定面）、回合循环（agentloop）的快照契约。

### 1.2 版本身份

workflow 的版本身份是 kernel `sop.Version` 的三元组（Definition / Version /
Digest），由 `workflow/version.go` 的 `buildSopVersion` 从图投影而来：

- **Definition**：默认 `runtime.workflow`（宿主可用 `Config.DefinitionID` 换）；
- **Version**：宿主显式给 `Config.VersionID` 时用它；不给则由图内容派生；
- **Digest**：图内容的摘要。

投影边界（照抄 `workflow/version.go` 的声明，不另造一套）：步骤 / 依赖 / 输入
绑定 / 类别 / 失败策略 / 尝试次数 / 执行体进摘要；`When` 只投影为
`runtime:func`；人工闸的专有配置不进摘要。

**版本升级必须换 ID**：同名版本内容变了会被显式拒绝，而不是被当成同一个版本
继续跑。

### 1.3 两种升级形态

| 形态 | 宿主做了什么 | 版本身份 | 在跑实例 |
|---|---|---|---|
| 代码升级 | 换节点实现，图形状不变 | 不变 | 旧实例可由新代码接手（已完成节点不重跑、旧产出保留） |
| 版本升级 | 换 `Config.VersionID` | 变了 | 旧实例拒绝新版本（`sop.ErrVersionMismatch`） |

## 2. 升级矩阵

行 = 升级场景；列 = 宿主在升级后对在跑实例做的操作。每格 = 预期行为 + 真实
用例指针；没有判据的格显式写「未支持」并说明原因（**不许留空**）。

<!-- upgrade-matrix:start -->

| 场景 | Run | Resume | ReturnTo | Approve | 事件消费 |
|---|---|---|---|---|---|
| **UM-01** 同版本身份换代码（节点实现升级、图形状不变） | 旧代码留下的半截实例由新代码续跑：已完成节点不重跑、旧产出逐字保留、新节点用新实现 → `workflow.TestUpgradeNewCodeResumesInterruptedRun` | 新代码按原版本身份恢复挂起中的运行并跑完剩余节点 → `workflow.TestUpgradeSameVersionNewCodeTakesOver` | 退回语义与版本身份无关（目标节点重跑、令牌换新）→ `workflow.TestGateReturnToRerunsTarget` | 人工闸批准按原版本落决策，审批仍绑定挂起时的输入摘要 → `workflow.TestUpgradeSameVersionNewCodeTakesOver`、`workflow.TestGateApprovalBindsInputVersion` | 升级前后的事件流同属一个 run、类型都在 workflow 事件词表内，投影面照常消费 → `workflow.TestUpgradeSameVersionNewCodeTakesOver`、`trace.TestWorkflowStepAttemptProjection` |
| **UM-02** 版本身份升级（宿主换 `Config.VersionID`） | 新版本对在跑实例显式拒绝（`sop.ErrVersionMismatch`）；新开实例走新版本 → `workflow.TestUpgradeVersionIdentityChangeRejectsOldRun` | 新版本接手挂起中的旧实例被显式拒绝，旧实例保持挂起态 → `workflow.TestUpgradeVersionIdentityChangeRejectsOldRun` | 新版本对旧实例落退回应被显式拒绝 → `workflow.TestUpgradePendingGateReturnToRejectedByNewVersion` | 新版本对旧实例落批准被显式拒绝 → `workflow.TestUpgradeVersionIdentityChangeRejectsOldRun` | 拒绝发生在任何状态推进之前 ⇒ 旧实例不产生推进事件 → `workflow.TestUpgradeVersionIdentityChangeRejectsOldRun` |
| **UM-03** 同名版本内容变化（VersionID 未换、图形状变了） | 摘要不符 ⇒ 显式拒绝 → `workflow.TestUpgradeSameVersionContentChangeRejectsOldRun`、`workflow.TestExplicitVersionContentMismatch` | 同判据 ⇒ 显式拒绝 → `workflow.TestUpgradeSameVersionContentChangeRejectsOldRun` | 同判据 ⇒ 显式拒绝 → `workflow.TestUpgradeSameVersionContentChangeRejectsOldRun` | 同判据 ⇒ 显式拒绝 → `workflow.TestUpgradeSameVersionContentChangeRejectsOldRun` | 拒绝时旧实例不产生推进事件 → `workflow.TestUpgradeSameVersionContentChangeRejectsOldRun` |
| **UM-04** 挂起中换版（人工闸等待决策时换版） | 新版本不得作用到旧实例；新实例走新版本，两个实例的版本绑定互不串 → `workflow.TestUpgradePendingGateOldVersionResumesOldRun` | 新版本接手被拒；按原版本恢复成功 → `workflow.TestUpgradePendingGateOldVersionResumesOldRun` | 新版本落退回应被拒；按原版本退回生效（目标重跑、令牌换新）→ `workflow.TestUpgradePendingGateReturnToRejectedByNewVersion` | 按原版本落批准成功；新版本落批准被拒 → `workflow.TestUpgradePendingGateOldVersionResumesOldRun` | 旧实例的事件流只带旧 run 的身份，新版本只碰新实例 ⇒ 换版不串事件 → `workflow.TestUpgradePendingGateOldVersionResumesOldRun` |
| **UM-05** 旧快照（存量快照没有版本身份） | 首次续跑补绑当前版本身份后继续执行 → `workflow.TestLegacySnapshotBindsVersion` | 未支持（本仓没有产出「无版本身份的挂起快照」的路径：挂起快照必带版本字段 ⇒ 这一格没有可判据可钉） | 未支持（存量旧快照没有可退回的挂起锚点） | 未支持（存量旧快照没有可批准的挂起锚点） | 未支持（存量旧快照的事件流不在本仓的产出面内，没有判据可钉） |
| **UM-06** PG 形态滚动升级（真 PostgreSQL） | 旧版本写入 PG 快照 → 新代码接手（已完成节点不重跑、旧产出逐字保留）→ `workflow.TestPGUpgradeOldVersionSnapshotTakenOverByNewCode` | 版本身份不同的执行器被拒；同版本身份的新代码接手成功 → `workflow.TestPGUpgradeOldVersionSnapshotTakenOverByNewCode` | 未支持（PG 形态只覆盖「快照 + 事件同事务落库 → 新代码接手」这条路径；退回语义与内存形态同判据，见 UM-04） | 未支持（PG 形态的审批走同一 Resume 路径，见本行 Resume 列） | 事件与快照同事务落库（Joint 面），PG 里读得到旧版本的挂起事件 → `workflow.TestPGUpgradeOldVersionSnapshotTakenOverByNewCode` |
| **UM-07** CLI 事件协议解析失败降级（Harness 面） | 未支持（Harness 面不接 workflow 的运行面：外部执行由 kernel `delegate.Executor` 承担） | 未支持（Harness 的续跑走 `external_session=` 约束，与版本身份无关；接入面见 `docs/EXTERNAL-HARNESS.md`） | 未支持（Harness 面没有退回语义） | 未支持（Harness 面没有人工闸审批语义） | 协议解析失败钉死为 partial + 显式缺失项（不冒充 full）：有事件但有坏行 ⇒ partial 且列出坏行；全是坏行 ⇒ 解析失败并合成 partial → `externalharness.TestCodexParseBadLineDegradesToPartial`、`externalharness.TestCodexParseOnlyBadLinesIsParseFailure`、`externalharness.TestCodexParseFailureThroughExecutorIsPartial`、`externalharness.TestUnparseableOutputIsNotFull` |

<!-- upgrade-matrix:end -->

## 3. 兼容纪律清单

三类面各自回答同一个问题：**这类格式变了会怎样？** 答案只有两种：
**显式拒绝**（宿主看得到错误、能改决定）或**静默错**（宿主看不到、结果错）。
后者一律禁止——本清单逐条落面。

### 3.1 快照格式面

稳定面（判据在 `workflow/state.go` 的字段键常量）：`input`、
`definition_id`、`version_id`、`version_digest`、`pending_node`、
`pending_token`、`pending_target`、`pending_prompt`、`pending_attempt`、
`pending_digest`、`pending_deadline`，以及带前缀的 `output.`、
`node_status.`、`attempt.`、`error.`、`gate_decision.`、`gate_return_to.`。

**显式拒绝**（宿主拿到错误，不静默续跑）：

- 版本身份变了（`definition_id` / `version_id` 不同）⇒ `sop.ErrVersionMismatch`
  （落点：`workflow/engine.go` 的 `bindVersion`）；
- 同名版本内容变了（`version_digest` 不同）⇒ 同上；
- 根输入与快照不一致 ⇒ `workflow.ErrInputMismatch`；
- 挂起令牌对不上 ⇒ `workflow.ErrStaleDecision`；
- 挂起期间输入摘要变了 ⇒ `workflow.ErrGateInputChanged`；
- 快照字段反序列化失败 ⇒ 直接报错（fail-closed，不猜值）；
- 快照状态不在词表内、或图增长 ⇒ `workflow.ErrBlocked`（需显式 `Reopen` /
  `Rerun`）；
- 决策时限已过 ⇒ `workflow.ErrGateExpired`。

**静默错**（禁止；改这些必须同时升版本身份）：

- 改字段**键名**（读侧认不出 ⇒ 状态丢失）；
- 删掉 `definition_id` / `version_id` / `version_digest` 任一（版本绑定被抹 ⇒
  旧快照被当新快照接管）；
- 改字段值的编码（JSON / base64 形态）；
- 把完成集（`Done`）的**顺序**当语义（顺序不是语义，判据是集合）。

### 3.2 事件形状面

稳定面（词表在 `workflow/events.go`，投影在 `trace/workflow.go`）：六种
workflow 事件（运行开始 / 步骤开始 / 步骤收口 / 人工闸挂起 / 人工闸超时 /
运行收口），载荷带 `run_id`；步骤载荷带 `node_id`、`kind`、`attempt`、
`status`；人工闸载荷带 `pending_token`、`input_digest`。

**显式拒绝**：事件类型不在词表内时，投影面**不投影**（`trace` 的未知类型
分支）。注意这不是「拒绝」而是「不认」：事件面变更必须**同时**改投影面并用
`trace.TestWorkflowStepAttemptProjection` 钉住，否则消费侧会静默丢事件。

**静默错**（禁止）：

- 改载荷键名（`run_id` / `node_id` / `status`）；
- 从人工闸载荷里删掉 `pending_token`（决策人拿不到锚点）；
- 改事件类型词形而不改投影面（消费侧静默丢事件）。

### 3.3 存储表结构面

稳定面（DDL 在 `pgstore/schema.go`）：建表全是 `CREATE TABLE IF NOT EXISTS`，
补列全是 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` ⇒ **加列是兼容方向**，
不改既有列的语义。

**显式拒绝**（落库或读回失败，fail-closed）：

- 删列 / 改列类型 / 改主键与序号语义 ⇒ 写入或读回报错；
- 快照字段值形态改了但键没改 ⇒ 反序列化报错（`workflow/state.go` 的
  fail-closed 分支）。

**静默错**（禁止）：

- 改快照表的字段语义（表没变、键变了 ⇒ 状态丢）；
- 改事件表 id 的水位线语义（事件面会漏读或重读）；
- 给既有表加 NOT NULL 列而没有默认值（历史行读不出来）。

### 3.4 三类面的共同纪律

- **版本升级必须换 ID**：宿主换 `Config.VersionID`；仓内改图但语义变了也要换
  （同名版本内容变化会被显式拒绝——这是保护，不是麻烦）。
- **升级面要么显式拒绝，要么不动**：任何「看起来兼容」的改动，先问三个问题：
  旧快照读得懂吗、旧事件消费得了吗、旧表读得出来吗。
- **Experimental 不在兼容承诺内**：本仓包全是 Experimental（定级见
  `api-lifecycle.yaml`），本矩阵是**仓内自用的滚动升级纪律**，不是对外的兼容
  承诺。

## 4. 门禁与复跑

矩阵不是文档摆设：仓内门禁逐条核对指针。

- 门禁脚本：`scripts/check-upgrade-matrix.sh`（抽矩阵 → 逐格查指针 → 核测试
  函数真实存在；缺一即红）。
- 接入点：`.github/workflows/ci.yml` 的 test 作业。
- 本地复跑：

```bash
bash scripts/check-upgrade-matrix.sh
go test ./workflow/ -run 'TestUpgrade' -count=1
go test ./externalharness/ -run 'TestCodexParse|TestUnparseableOutput' -count=1
```

PG 形态（真 PostgreSQL；没有库时显式 skip，不伪造结果）：

```bash
GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable \
  go test ./workflow/ -run '^TestPG' -count=1
```
