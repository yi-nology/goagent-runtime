# 共享语义对照矩阵（workflow 面 vs cluster 面）

> 本文件是 issue #176 的交付物：README 把两种执行模型钉在「谁决定下一步」，
> 同时声明共享的是 Run / Step / Checkpoint / Event / Cancellation 语义与读面。
> 本文件把那句声明拆成**逐项可判**的对照表：每一项给 workflow 侧证据、
> cluster 侧证据、一致性断言（用例名）与判定；判为「分立」的项写明边界。
>
> **机器登记段**（下文 §4 的 shared-semantics 围栏）由
> `scripts/check-shared-semantics.sh` 逐条核对：登记的 file:line 必须真实存在、
> 用例名必须真实存在、PG 形态的包必须真被 CI 的 integration 作业跑到——
> **缺一即红**。改语义 ⇒ 改代码 ⇒ 用例红 ⇒ 改本文件 ⇒ 门禁绿。

## 0. 两侧是什么

| 面 | 包 | 下一步由谁决定 | 证据入口 |
|---|---|---|---|
| 单机定步面 | `workflow` | 依赖图（确定性流程） | `workflow/engine.go`（执行器）、`workflow/exec.go`（执行路径）、`workflow/gate.go`（人工闸） |
| 集群多副本面 | `cluster` | 模型（自主决策）+ 任务板认领 | `cluster/cluster.go`（装配与读面）、`cluster/worker.go`（执行纪律）、`cluster/approve.go`（审批恢复） |

cluster 形态的**执行引擎**是 `agentloop.Loop`（`cluster/worker.go:158`
的 `newExecLoop` 装配的就是它），因此 cluster 侧的语义证据同时引用
`cluster/` 与 `agentloop/` 两处行号。分立声明的原文出处：`README.md:242`。

## 1. 对照矩阵

判定口径：**一致** = 两侧行为同款且有跨面对账用例钉住；**分立** = 两侧行为
确实不同（已显式降级并写明边界），不允许「声明共享、行为分叉」的中间态。

| 编号 | 共享语义项 | 一致性断言（同一输入形状 ⇒ 同终态口径 + 同事件形状） | workflow 侧证据 | cluster 侧证据 | 判定 |
|---|---|---|---|---|---|
| S1 | Run 身份（会话/快照身份） | 两侧都用**调用方给的 ID**当会话与快照身份；事件载荷都带 `run_id` | `workflow/engine.go:200`、`workflow/state.go:73`、`workflow/events.go:53` | `cluster/cluster.go:645`、`agentloop/history.go:94` | 一致 |
| S1b | Run 身份（执行身份取源） | workflow 的执行身份 = 调用方给的稳定 runID；cluster 的执行身份 = **每次执行新铸** | `workflow/events.go:53`、`workflow/engine.go:200` | `agentloop/events.go:24`、`agentloop/loop.go:370` | **分立** |
| S2 | Checkpoint 恢复 | 打断后两侧都**不落终态快照**；同 ID 再执行从已落快照续跑（已完成工作不重做）；快照序号严格递增 | `workflow/engine.go:385`、`workflow/engine.go:442`、`workflow/state.go:131` | `cluster/worker.go:589`、`cluster/worker.go:599`、`agentloop/loop.go:300` | 一致 |
| S3 | 取消（执行中断） | 中断后两侧快照都停在**非终态 running**，工作可续跑 | `workflow/exec.go:65`、`workflow/exec.go:66` | `cluster/worker.go:603`、`cluster/worker.go:607` | 一致 |
| S3b | 取消（中断的读面与事件面） | workflow 读面 `interrupted` 且**不出**终态事件；cluster 读面 `failed` 且**出** `agent.session_status{failed}` | `workflow/exec.go:68`、`workflow/exec.go:71` | `agentloop/loop.go:431`、`agentloop/loop.go:432`、`cluster/cluster.go:767` | **分立** |
| S3c | 取消（会话级显式取消） | 控制面 cancel 信号**只有 cluster 面有**，落 `cancelled` 终态 | `workflow/engine.go:53` | `agentloop/control_loop.go:26`、`agentloop/control_loop.go:91`、`cluster/worker.go:440` | **分立** |
| S4 | 挂起与审批 | 挂起是**非终态**（`waiting_approval`）；恢复锚点必须精确匹配；挂起 ≠ 完成（任务归还不 Complete） | `workflow/exec.go:258`、`workflow/exec.go:295`、`workflow/gate.go:149` | `cluster/worker.go:481`、`cluster/worker.go:498`、`cluster/approve.go:46`、`agentloop/approval.go:118` | 一致 |
| S5 | 陈旧拒绝 | 陈旧锚点 **fail-closed**：不落决策、不施加副作用、原挂起仍可恢复；并发决策单赢家 | `workflow/gate.go:131`、`workflow/gate.go:127` | `agentloop/approval.go:142`、`cluster/approve.go:60`、`cluster/approve.go:93` | 一致 |
| S6 | 事件读面 | 每个事件载荷都带 `run_id`；收尾事件都带 `status`，取值同出自 contract 词表 | `workflow/events.go:53`、`workflow/events.go:74`、`workflow/exec.go:53` | `cluster/cluster.go:137`、`cluster/cluster.go:682`、`agentloop/events.go:48` | 一致 |
| S6b | 事件读面（类型词表） | 事件类型族不共享：`workflow_*` vs `agent.*` | `workflow/events.go:16` | `agentloop/loop.go:74` | **分立** |
| S7 | 产物失效 | 只有 workflow 面有产物失效读面（K-03 失效传播，投影 kernel `sop.Invalidate`） | `workflow/artifact.go:39`、`workflow/artifact.go:65`、`workflow/artifact.go:36` | `cluster/worker.go:158` | **分立** |
| S8 | 终态口径 | 同一输入形状，两侧收口到**同一个状态词**，且同属 contract 的终态类 | `workflow/exec.go:53`、`workflow/exec.go:74`、`workflow/engine.go:449` | `agentloop/loop.go:511`、`agentloop/loop.go:431`、`cluster/cluster.go:646` | 一致 |

判定统计：**一致 7 项**（S1、S2、S3、S4、S5、S6、S8，均有跨面对账用例），
**分立 5 项**（S1b、S3b、S3c、S6b、S7，边界见 §2）。

## 2. 分立语义的显式裁决

分立不是「忘了对齐」，是**写明边界的两套语义**。每条给出：分立在哪、
为什么两侧不同、宿主该怎么用。

### S1b 执行身份取源（分立）

- **分立点**：`Result.RunID` 与事件载荷里的 `run_id`。
- workflow 面：复用调用方给的 runID（`workflow/events.go:53`、
  `workflow/engine.go:200`）——同 runID 续跑 ⇒ 同一执行身份。
- cluster 面：每次 Run/Approve 铸造一个新 runID（`agentloop/events.go:24`、
  `agentloop/loop.go:370`），会话身份（快照 RunID）另算（`agentloop/history.go:94`）。
- **为什么**：Trace 的 Session→Run 两级锚点（`trace/trace.go:48`）要求一次执行
  一个 runID；workflow 的图级流程没有「轮」的概念，复用稳定 runID 更贴合
  「同 runID 再 Run 即续跑」。
- **边界**：**会话/快照身份两侧共享**（都等于调用方给的 ID）；**执行身份不共享**。
  宿主做跨面关联时按会话身份关联，不要把 workflow 的 runID 与 cluster 的
  runID 当同一层锚点。

### S3b 中断的读面与事件面（分立）

- **分立点**：执行被 ctx 中断时，两侧的**读面状态词**与**终态事件**。
- workflow 面：读面 `interrupted`（`workflow/exec.go:68`），且中断分支直接
  return、**不出**终态事件（`workflow/exec.go:71` 是失败分支，中断走不到）。
- cluster 面：读面 `failed`（`agentloop/loop.go:431`），且**出**
  `agent.session_status{failed}`（`agentloop/loop.go:432`）；但快照**不落**
  终态（ctx 已取消时不提交）。
- **边界**：**持久面共享**（两侧快照都停在非终态，见 S3）；**读面与事件面分立**。
  cluster 侧的执行中断**没有结果事件**——等待方 `Cluster.Wait`
  （`cluster/cluster.go:565`）会等到超时（`cluster/cluster.go:767`），
  因为那不是「这次执行失败了」，而是「这次执行没跑完，别的副本会接手」。

### S3c 会话级显式取消（分立）

- **分立点**：控制面 cancel 信号。
- cluster 面有：`agentloop/control_loop.go:26` 置 `cancelled`、
  `agentloop/control_loop.go:91` 落终态快照；`cluster/worker.go:440` 在认领面
  跳过已取消的会话。
- workflow 面没有：`workflow.Config`（`workflow/engine.go:53`）没有控制面接缝，
  它的中断路径永远停在 running。
- **边界**：**这是分立能力，不是行为分叉**——workflow 的执行模型没有会话级
  「停止这个会话」的语义，宿主要停就取消 ctx（走 S3）。cluster 侧的会话级取消
  是终态（不可续跑），与执行中断（可续跑）不是一回事。

### S6b 事件类型词表（分立）

- **分立点**：事件**类型名**。
- workflow 面用 `workflow_*` 族（`workflow/events.go:16`），cluster 面的执行
  引擎用 `agent.*` 族（`agentloop/loop.go:74`），cluster 另有结果事件
  `session.result`（`cluster/cluster.go:137`）。
- **边界**：**载荷键共享**（`run_id`、`status`，见 S6）；**类型词表分立**——
  这是 ADR-0011 的既定分立，不合并。

### S7 产物失效（分立）

- **分立点**：产物摘要失效判定。
- workflow 面有：`workflow/artifact.go:39` 的 `Stale` 读面，投影 kernel 的
  `sop.Invalidate`（`workflow/artifact.go:65`），无产物记录时 fail-closed
  进重开集（`workflow/artifact.go:36`）。
- cluster 面没有：cluster 的执行引擎装配面（`cluster/worker.go:158`）没有产物
  接缝，也就没有对应的失效判据与重开面。
- **边界**：**产物失效是 workflow 执行模型独有能力**，不进共享面。cluster 形态
  的等价问题（工具副作用重不重施）由**副作用幂等闸**回答，不属于本矩阵。

## 3. 对账用例与复跑入口

跨面对账用例分两层：

| 层 | 文件 | 覆盖 | 复跑命令 |
|---|---|---|---|
| 内存形态 | `cluster/shared_semantics_test.go` | S1、S2、S3、S3b、S3c、S4、S5、S6、S6b、S7、S8 | `go test ./cluster/ -run TestShared -count=1` |
| 真 PG 形态 | `cluster/shared_semantics_pg_test.go` | S4、S5（跨副本认领/租约/收场同事务与快照序号跨进程单调） | `GAK_PGREF_DSN=… go test ./cluster/ -run TestPGShared -count=1` |

- 内存形态里 cluster 侧用 `agentloop.Loop`（cluster 的执行引擎本体），
  PG 专属的分布式部分（任务板认领、租约、收场同事务）由真 PG 形态对账——
  **那部分没有替身可证**。
- 真 PG 形态放在 `cluster/` 包下，是因为 CI 的 integration 作业只跑
  `./pgstore/` 与 `./cluster/` 两个包（见 `.github/workflows/ci.yml`），
  放在别的包里就只是「本地跑过」。
- 没有 `GAK_PGREF_DSN` 时 PG 用例**显式 skip 并写明起法**（不伪造结果）：
  `make integration`（起本地 postgres 容器后真跑），或
  `GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/gakref?sslmode=disable go test ./cluster/ -count=1`。

## 4. 机器登记段

下面这段由 `scripts/check-shared-semantics.sh` 逐条核对（列以竖线分隔：
编号 | 判定 | workflow 侧证据 | cluster 侧证据 | 一致性断言用例名 | 运行包 | 形态 | 裁决要点）：

```shared-semantics
S1|一致|workflow/engine.go:200,workflow/state.go:73,workflow/events.go:53|cluster/cluster.go:645,agentloop/history.go:94|TestSharedRunIdentitySameAcrossFaces|./cluster/|内存|会话与快照身份两侧同源：都等于调用方给的 ID，且都随事件载荷的 run_id 出去
S1b|分立|workflow/events.go:53,workflow/engine.go:200|agentloop/events.go:24,agentloop/loop.go:370|TestSharedRunIdentitySameAcrossFaces|./cluster/|内存|执行身份取源分立：workflow 复用稳定 runID，cluster 每次执行新铸（Trace 的 Session→Run 两级锚点）；会话身份仍共享
S2|一致|workflow/engine.go:385,workflow/engine.go:442,workflow/state.go:131|cluster/worker.go:589,cluster/worker.go:599,agentloop/loop.go:300|TestSharedCheckpointResumeSameAcrossFaces|./cluster/|内存|打断不落终态快照、同 ID 续跑不重做已完成工作、快照序号严格递增，三点两侧同款
S3|一致|workflow/exec.go:65,workflow/exec.go:66|cluster/worker.go:603,cluster/worker.go:607|TestSharedCancelLeavesWorkResumableOnBothFaces|./cluster/|内存|执行中断两侧都只保留可续跑状态、不落终态
S3b|分立|workflow/exec.go:68,workflow/exec.go:71|agentloop/loop.go:431,agentloop/loop.go:432,cluster/cluster.go:767|TestSharedCancelReadFaceDiverges|./cluster/|内存|读面状态词与终态事件分立：workflow 是 interrupted 且不出终态事件；cluster 是 failed 且出 session_status failed；cluster 侧中断不出结果事件，等待方按超时收口
S3c|分立|workflow/engine.go:53|agentloop/control_loop.go:26,agentloop/control_loop.go:91,cluster/worker.go:440|TestSharedSessionLevelCancelOnlyOnClusterFace|./cluster/|内存|控制面取消只有 cluster 面有并落 cancelled 终态；workflow 装配面无控制面接缝，中断永远停在 running
S4|一致|workflow/exec.go:258,workflow/exec.go:295,workflow/gate.go:149|cluster/worker.go:481,cluster/worker.go:498,cluster/approve.go:46,agentloop/approval.go:118|TestSharedSuspensionApprovalSameAcrossFaces,TestPGSharedSuspensionAndStaleDecisionAcrossFaces|./cluster/|内存+PG|挂起是非终态、恢复锚点精确匹配、挂起不等于完成（任务归还不 Complete），两侧同款
S5|一致|workflow/gate.go:131,workflow/gate.go:127|agentloop/approval.go:142,cluster/approve.go:60,cluster/approve.go:93|TestSharedStaleDecisionRejectedOnBothFaces,TestPGSharedSuspensionAndStaleDecisionAcrossFaces,TestPGSharedConcurrentDecisionSingleWinnerAcrossFaces|./cluster/|内存+PG|陈旧锚点 fail-closed：不落决策、不施加副作用、原挂起仍可恢复；并发决策单赢家（workflow 靠快照序号、cluster 靠任务认领）
S6|一致|workflow/events.go:53,workflow/events.go:74,workflow/exec.go:53|cluster/cluster.go:137,cluster/cluster.go:682,agentloop/events.go:48|TestSharedEventShapeCarriesRunIdentity|./cluster/|内存|载荷共享 run_id 与 status 键；收尾事件都带 status 且同取 contract 词表
S6b|分立|workflow/events.go:16|agentloop/loop.go:74|TestSharedEventShapeCarriesRunIdentity|./cluster/|内存|事件类型族不共享：workflow_ 族对 agent. 族（ADR-0011 既定分立，不合并）
S7|分立|workflow/artifact.go:39,workflow/artifact.go:65,workflow/artifact.go:36|cluster/worker.go:158|TestSharedArtifactInvalidationOnlyOnWorkflowFace|./cluster/|内存|产物失效是 workflow 执行模型独有能力（投影 kernel sop.Invalidate）；cluster 执行引擎装配面无产物接缝，无对应判据与重开面
S8|一致|workflow/exec.go:53,workflow/exec.go:74,workflow/engine.go:449|agentloop/loop.go:511,agentloop/loop.go:431,cluster/cluster.go:646|TestSharedTerminalStatusVocabulary|./cluster/|内存|同一输入形状两侧收口到同一状态词，且同属 contract 的终态类
```

## 5. 与 issue #176 验收标准的对应

| issue §4 验收标准 | 本文件的落点 |
|---|---|
| 共享语义对照表成文（每项带 file:line 证据） | §1 矩阵 + §4 机器登记段（门禁逐条核对 file:line 真实存在） |
| ≥ 5 项有一致性对照用例（取消/挂起恢复/陈旧拒绝/事件形状/终态口径） | 7 项一致（S1、S2、S3、S4、S5、S6、S8），对应用例见 §3；取消=S3、挂起恢复=S4、陈旧拒绝=S5、事件形状=S6、终态口径=S8 |
| 无双面对照的项显式降级为「分立」并写明 | §2 逐条裁决（S1b、S3b、S3c、S6b、S7），分立边界各有 file:line 与用例钉住 |
| 既有 pg 用例零回归 | 既有 `workflow/pg_test.go` 与 `cluster/pg_cluster_failure_test.go` 未改动；新用例只在 `cluster/` 下新增两个文件 |
