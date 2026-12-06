---
title: ADR-0015 · Human Gate 持久化挂起与集群恢复
description: 挂起等审批不是完成——工作流 Gate 增加输入摘要绑定、决策时限与退回指定节点；集群把 waiting 会话归还任务并按 checkpoint 状态跳过认领，`Cluster.Approve` 走「认领 → Loop.Approve → 同事务收场」，与单机同一条判据。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳（Accepted） |
| **日期** | 2026-12-06（runtime#84；同族 #81 的集群断点一并修复） |
| **背景** | #80 落了工作流节点级 Gate（挂起快照 + `Resume` + 令牌），但三处缺口没闭合：① 审批没有绑定「被批准的输入版本」——挂起期间的输入变化无法识别，旧审批可能被复用到新输入上；② 没有决策时限与退回指定节点（`expired` 词表在 kernel 存在但 runtime 没用起来）；③ 集群形态是**实锤断点**：`runClaimedTask` 对 `loop.Run` 的返回值无条件 `Finish`，`waiting_approval` 的会话被标完成，而 `Cluster` 又没有 `Approve` 入口——单机 `Session.Approve` 的能力在集群不可用。上游 K-04（Artifact 契约）尚未落地，不能把审批版本绑定写成 ArtifactRef。 |
| **决策** | ① **工作流 Gate 增强**（仍复用 #80 的令牌/尝试号判据）：`Gate.Timeout` 决策时限，`Run`/`Resume` 入口物化为 `contract.StatusExpired` + 运行 failed（`ErrGateExpired`），显式 `Rerun` 才会再次挂起；`ReturnTo(runID, token, targetNode, decision)` 把 target 移出 Done 后交给 kernel `checkpoint.BuildPlan` 重算，target 及其下游级联重跑（退回是拒绝当前方案，不做输入摘要绑定）；批准时校验挂起时记录的**输入摘要**（`SHA-256` of canonical `Values`），不一致拒绝恢复（`ErrGateInputChanged`），`Gate.NoInputBinding` 可关闭。② **令牌仍是 `nodeID#attempt`**：重跑/再次挂起换新令牌，陈旧/重复决策 fail-closed；`OnDecision` 要求幂等（决策映射成功但快照未提交的崩溃窗口会重放）。③ **集群挂起语义**：`waiting_approval` **不是完成**——写 waiting 结果事件 + 归还任务（`pgstore.Apply` 同一事务），不 `Complete`；`claimReadyTask` 按 checkpoint 状态跳过 waiting 会话（taskboard 状态词表是 kernel 的，本包不新增 `waiting` 状态）。④ **`Cluster.Approve`**：认领任务（taskboard 原子判据）→ `agentloop.Loop.Approve`（与单机同一条判据）→ 结果回传与任务收场同一事务（`pgstore.Finish`）；审批后再次挂起则重复「waiting 事件 + 归还」。并发 Approve 只有一个赢家（认领），输家 `ErrTaken`/`ErrTerminal`；陈旧 `callID` 被 agentloop 精确匹配拒绝。`Cluster.Pending` 只读取回 `PendingCallID`（进程死在「提交 waiting 快照」与「写结果事件」之间的恢复入口）。⑤ **版本绑定用输入摘要而不是 ArtifactRef**：K-04 未落地，runtime 只能用内容摘要表达「审批看到的是这一版输入」；K-04 落地后把摘要替换为 `ArtifactRef`，语义不变。 |
| **后果** | ① 集群挂起会话不再被误标完成，恢复入口可用，单机/集群共享 `Approve` 语义；② 挂起期间 worker 不空转重领（认领面每次候选多一次快照读——换取语义正确，任务量级下可接受）；③ 审批与输入版本绑定，上游变化后旧审批不能放行；④ 超时与退回是显式状态（expired / 退回留痕），不静默卡在 waiting；⑤ 不新增 kernel 契约、不新增 taskboard 状态、不建审批中心；⑥ #81 的完整控制指令面（Pause/Steer/Queue/Takeover 等）仍等 K-02，本 ADR 只修集群挂起断点与 Gate 机制。 |
| **依据** | runtime#84、#81（集群断点）；ADR-0010（两模型分立）；ADR-0014（workflow 执行器与 Gate 基础）；`agentloop/approval.go`（三态 + `Approve` 精确匹配）；kernel `contract.StatusExpired` / `checkpoint.BuildPlan` / `taskboard`（认领 + 租约 + 终态判据）；`pgstore.Apply`（跨面同一事务）；用例：workflow 超时/摘要/退回/并发恢复（`workflow/engine_test.go`、`workflow/pg_test.go`）、集群挂起不完成 + 并发审批（`cluster/pg_cluster_approval_test.go`，真 PG）。 |

&gt; **一句话结论**：挂起等审批不是完成——工作流 Gate 增加输入摘要绑定、决策时限与退回指定节点；集群把 waiting 会话归还任务并按 checkpoint 状态跳过认领，`Cluster.Approve` 走「认领 → Loop.Approve → 同事务收场」，与单机同一条判据。

---

## 集群为什么不用新任务状态表达 waiting

`taskboard.State` 是 kernel 的状态词表（open / claimed / done / failed），runtime 不能新增 `waiting`：那会让内核的状态判据（`Claimable` / `Terminal`）出现第二份词表。本包的选择是把 waiting 编码在它**本来就在的地方**——checkpoint 快照的 `Status`：

- 挂起时归还任务（open），但 `claimReadyTask` 读快照状态，`waiting_approval` 的候选不认领；
- 审批时 `Cluster.Approve` 认领任务，`Loop.Approve` 落决策；审批后的结果或下一次挂起决定任务是否 `Finish`；
- 读不到快照（从未执行）不跳过；读失败按「挂起」处理（fail-closed：宁可少领一拍，不把状态不明的任务再执行一遍）。

代价是认领面每个候选多一次快照读；换来的是「不新造状态词表」与「挂起不空转」。

## 输入摘要 vs ArtifactRef

K-04（Artifact 契约）没有落地前，`ArtifactRef` 不存在，runtime 不能自造一套字段名与 kernel 抢词表。本 ADR 用**输入摘要**表达审批的版本绑定：

- 输入 = 节点解析后的 `Input{Run, Values}`，canonical JSON（map 键序由 encoding/json 排序）→ SHA-256；
- 挂起时写入快照，批准时重算比对；不一致 ⇒ `ErrGateInputChanged`（运行保持 waiting，宿主可拒绝/退回/重新审批）；
- 摘要只覆盖**输入**，不覆盖下游产物；K-04 落地后把 `pending_digest` 替换为 `ArtifactRef`，审批对象从「输入版本」扩展到「产物版本」。

## 不做什么（拒收面）

- **不**在 taskboard 新增 waiting 状态（状态词表归 kernel）；
- **不**在 runtime 建审批中心/通知渠道/风险分级（宿主职责）；
- **不**自动重开超时后的运行（显式 `Rerun`）；
- **不**把 `Cluster.Approve` 做成第二个 agentloop（复用 `Loop.Approve`）；
- **不**在 K-04 落地前发明 ArtifactRef 字段。
