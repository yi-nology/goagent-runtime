# goagent-runtime

Agent 运行时装配层（只接线不另写判据——编排判据归 goagent-kernel）。

本仓上游：`agent` `guardx`（oagentkit）、`goagent-kernel`（yi-nology）、`oekit/*`。

> 项目站点（GitHub Pages）：https://yi-nology.github.io/goagent-runtime/

面向业务开发者的 **Agent 运行时装配层**，把 [goagent-kernel](https://github.com/yi-nology/goagent-kernel) 的确定性机制（状态/幂等/栅栏/预算/恢复）装配成「一个普通 Go 团队不读几十个包也能用」的运行时。

```
宿主产品            只写领域：系统提示、工具实现、模型供应商适配
goagent-runtime     本层：Loop / Workflow / 存储 / 事件 的接线与默认口径
goagent-kernel      判据：状态机 / 副作用闸 / 回合守卫 / 检查点
oagentkit / oekit   上游原语
```

**三个模板，按场景选**（能力、前提、证据都写在下文，不做没验证的承诺）：

- `NewEmbedded`：内存存储，单进程零依赖（测试 / 内嵌 / 一次性脚本）；
- `NewStandalone`：SQLite 单文件（WAL），进程重启可恢复（本机服务 / CLI / 边缘单点）；
- `cluster`：PostgreSQL + worker 池，多副本共享同一个 PG——集群内同一会话**有且只有一个副本在执行**，副本崩了由别的副本接管重跑，已施加的工具副作用**不会第二次施加**。

cluster 的前置是 kernel 侧两项 P0 已修复并发布（控制面权威介入原子审计 v0.64.3、租约持续故障失格 v0.64.1）。判据仍全部来自 kernel（`taskboard` 抢占/租约/接管代次、`sideeffect` 幂等闸、`roundguard` 预算、`eventbus` 事件面），本仓只做接线，不另写第二套。

## 版本与发布

- **发布说明**：GitHub Releases（每个版本的第一段是「下游要做什么」）与仓内 [CHANGELOG.md](CHANGELOG.md)——后者由家族工具 `matrix-tools/scripts/gen_changelogs.py` 从 git 历史生成，**勿手改**；站点的「版本记录」页是它的投影。
- **版本指针**：当前最新版本见 [Releases 页](https://github.com/yi-nology/goagent-runtime/releases)。本 README **不硬写版本号**——版本号的事实源是 tag 与 CHANGELOG，抄第二份只会漂。
- **一条纪律**：`go get` 拿到的模块里，CHANGELOG 必须含该 tag 自己那一段——tag 打在 CHANGELOG 生成之前就会缺段（`v0.6.3` 就是这么缺了一段，其修复随 `v0.6.4` 出货）。CI 的「CHANGELOG 同步校验」作业就是这条纪律的执行体。
## 为什么是独立仓

- kernel 的门禁核心是「内核包不拖存储驱动」；装配层必须直接装配 SQLite/PG 驱动与事件面，放进来会把那条判据开口子。
- 发版节奏不同：Runtime 的 Beta/RC/1.0 是产品层节奏，与 kernel 的机制版各发各的。

## 模板

| 模板 | 存储 | 适用 |
|---|---|---|
| `NewEmbedded` | 内存 | 单进程、测试、内嵌 |
| `NewStandalone` | SQLite 单文件（WAL） | 本机服务，进程重启可恢复 |
| `cluster` | PostgreSQL（多副本共享） | 多副本 / 高可用 worker 池 |

## SQLite 驱动名约束（选型红线）

`sqliteadapter` 用 `modernc.org/sqlite` 注册驱动名 **`"sqlite"`**。`database/sql` 的驱动注册表是**进程级全局态**：同名第二次 `sql.Register` 直接 `panic`——发生在 `init`，应用一行业务代码都跑不到，且报错不指明是哪个包引进来的第二个驱动。

- **全二进制只允许一个驱动注册 `"sqlite"`**。宿主若已链接别的同名驱动（如 `github.com/glebarez/go-sqlite`，modernc 的 fork），就**不得再拖入** `sqliteadapter` / `storage/sqlitestore`。
- 宿主自带 SQLite 驱动时的出路：① 只需要内存面 → 只 import `storage`（**零驱动边**，见「## 包」表）；② 要真 SQLite → 用宿主自己的驱动实现 kernel 的 `checkpoint.StoreCAS` 契约（判据归 kernel）。
- 排查线索：`panic: sql: Register called twice for driver sqlite` 即此冲突；`go list -deps <你的 main 包> | grep -E 'sqlite'` 看第二个驱动是谁引进来的。
- 本仓侧由 `make deps` 守着：纯判据包（`storage`）不得链数据库驱动，判据跑不起来即判红。
- 判据面与绑定面为什么这样分（以及拆分带来的破坏性变更），推导见 [ADR-0007](docs/adr/ADR-0007-驱动绑定归绑定包.md)。

## cluster：多副本形态（PG + worker 池）

- **形态**：多个副本共享一个 PostgreSQL。任一副本可接单、可执行；同一会话的执行权在集群内**有且只有一个副本**（认领 + 租约 + 接管代次，走 kernel `taskboard` 判据）；副本崩了，任务由别的副本接手；结果经 PG 事件面回传给等待方（跨副本事件面，不另造结果表）。
- **任务模型**：一个任务 = 一次待执行的会话；任务 ID = 会话 ID；同一会话再次投递 = 下一轮（已终态任务重新打开；进行中投递返回 `taskboard.ErrTaken`）。
- **前提**：接管后要「不重复施加副作用」，靠宿主声明**业务幂等键**（`pipeline.Tool.IdempotencyKey`，如订单号这类稳定键）——声明后同一业务动作无论由哪个副本施加都算同一次，闸判 `replayed`。未声明时沿用编排侧铸造的 `toolCallID`，此时跨副本接管这一步依赖模型给出稳定的 `tool_call_id`。
- **证据**：集成用例跑**真 PostgreSQL**（`cluster/pg_cluster_test.go`）：投递 → worker 执行 → 结果经事件面回传；两个独立副本抢同一会话时工具只被施加一次；副本领了任务却不收场（模拟被 SIGKILL）后另一副本接管，已施加的副作用不再施加。CI 的 integration job 提供真 PostgreSQL 跑这批用例；没有库时用例显式 skip，不伪造结果。
- **挂起审批 ≠ 完成**：执行返回 `waiting_approval` 时任务不 `Finish`——写 waiting 结果事件 + 归还任务（同一事务），认领面按 checkpoint 状态跳过 waiting 会话；`Cluster.Approve(ctx, sessionID, callID, approved)` 走「认领 → `agentloop.Loop.Approve` → 结果回传与收场同事务」，与单机 `Session.Approve` 同一条判据。并发审批只有一个赢家（taskboard 认领），陈旧 `callID` 被精确匹配拒绝；`Cluster.Pending` 只读取回 `PendingCallID`（挂起结果事件丢失时的恢复入口）；真 PG 回归见 `cluster/pg_cluster_approval_test.go`。
- **失败模式矩阵**（`cluster/pg_cluster_failure_test.go`，真 PG，runtime#40）：长任务租约续期（执行 > 2×TTL 期间竞争认领恒被拒）；双活窗口（旧持有者带过期令牌回来收场被拒、其结论不得对外可见）；工具结果未知（`Uncertain` 经事件面回传等待方）；取消 vs 在途（封口有界返回、任务不悬空、接管后成功施加恰一次）；优雅关闭排空与超时回落。
- **收尾语义**：`Close` = 立即取消在途（封口）→ 在途任务留待租约到期后被接管；`CloseGraceful(ctx)` = 停止认领新任务、在途**自然收场**后再关池，ctx 到期回落取消语义并**如实返回错误**（没排干净不许静默成成功）。两者幂等、可混用。已知边界：取消路径上 Safe 失败的副作用闸回收要等 `SideEffectTTL`（默认 30s，可配）才回到可认领——根治在 kernel 侧（清理 ctx 必须 cancel-proof），安全不变量（不重复施加）不破。

- **为何不整段换 kernel/worker.Loop（runtime#24 裁定，2026-11-26）**：Loop 同样走 List 全量（治不了列表量随任务数单调涨的 O(n)），且 `NewLoop` 强制要 Registry——cluster 架构里 worker 存活只靠租约过期推断，多副本 PG Registry 不存在，换 Loop 是语义扩容不是重构。家族先例（kernel#507）已裁「同形不抽、各自成文」，第三套池沿同一口径。已落地的改进：**单次 Claim 形态**（claimNext 筛出首个可领候选后只 Claim 一次，消掉竞争下的认领风暴，对齐 kernel/worker.Loop）；O(n) List 的根治已落地（runtime#173）：pgstore 实现 `taskboard.ReadyBoard.ClaimReady`（就绪索引 + 单查询 + `FOR UPDATE SKIP LOCKED`），`Config.ReadyBatch > 0` 时 worker 认领改走批量领取——空转副本不再全表扫（EXPLAIN 佐证见 `pgstore/board_ready_test.go`；1 万行表上空转一拍 ≈ 4.9ms，旧 List 路径 ≈ 14.9ms 且随任务量线性放大）。缺省零值 = 认领路径逐字不变；与 `ReconcileTakeover` 互斥（对账闸要求认领前问宿主），两者并存装配期拒绝。

## 最小接入

```go
rt, err := runtime.NewEmbedded(runtime.Config{   // standalone: NewStandalone(cfg, "/path/x.db")
    Model: myModel,          // 实现 chat.Model 接口（一个 Chat 方法）
    Tools: []pipeline.Tool{{
        Name: "查库存", Description: "...",
        Handler: func(ctx context.Context, args []byte) (string, error) { ... },
    }},
})
if err != nil { ... }
defer rt.Close()

session, err := rt.NewSession(ctx, runtime.SessionOptions{ID: "session-1"})
if err != nil { ... }

res, err := session.Run(ctx, "帮我查一下 A 仓库存")
// res.Status / res.Final / res.Rounds / res.ToolCalls / res.Uncertain
```

- `sessionID` 是恢复锚点：同一 ID 的多次 `Run` 共享历史，进程重启后同 ID 续跑即从快照恢复。
- `SessionOptions` 支持会话级覆盖（`System` / `Budget` / `Tools` / `Observer`，nil = 继承 Runtime 级，**只作用于本会话**）。
- 兼容入口 `rt.Run(ctx, sessionID, user)` 仍在（薄委托到 Session），老调用方零改动。

`chat.Model` 是供应商中立窄接口——任何模型 SDK 包一层适配即可接入，本仓不 import 任何具体供应商。

## Workflow 最小接入（runtime#182）

```go
wf, err := runtime.NewWorkflow(runtime.WorkflowConfig{   // 存储: WorkflowMemory()（缺省）/ WorkflowSQLite(path) / WorkflowPG(dsn, schema)
    Observer: collector.Sink(),                          // 观测读面（可选）
})
if err != nil { ... }
defer wf.Close()

app, err := wf.Bind(myGraph)                             // 定义图（workflow.NewGraph 的 Node 列表）
if err != nil { ... }

res, err := app.Run(ctx, "run-1", nil)                   // 执行 → waiting_approval（挂起是正常结果）
res, err = app.Resume(ctx, "run-1", res.PendingToken, true, []byte("ok"))  // 审批恢复 → succeeded
```

- 同一 runID 的并发入口**默认被所有权串行化**（#172 的 RunOwner，进程内闸；跨进程形态注入 `RunGate: workflow.BoardRunGate(...)`；显式关 `OwnershipDisabled: true`——三者在 `wf.Report()` 可查）。
- 存储三形态同一构造面同一 API；SQLite/PG 形态事件随快照单事务落库（Joint）；`wf.Bus()` 是事件读面。
- 可选接缝（`Artifacts` 产物失效 / `GateWorkspace` 闸挂起工作区）nil = 显式降级（引擎侧旧行为不变），不是静默缺失。
- 多副本（认领/租约/接管）走 cluster 包——同一判据的分布式形态，本 facade 不重复装配。

## 流式模型（保 SSE 逐片体验）

`chat.Model` 仍是**单方法非流式契约**（`Chat(ctx, ChatRequest) (ChatResponse, error)`）——老宿主零改动。但保流式的宿主不必再各写一座「Stream 聚合桥」：

- **承载面**：`chat.Delta` 带 kind + text，可选带 `ToolCall`（`Index` 分组键 + 参数片段）与 `Usage`（token 计量）。
- **归并器**：`chat.DeltaAggregator` 按 `Index` 归并工具调用、累计 usage——**归并规则在框架侧一份实现**（宿主不再各写各的）。宿主侧只剩「把 SDK 的 chunk 搬成片段」与 EOF/错误上抛。
- **旁路**：`ChatRequest.OnDelta` 是可选回调，模型不调用即回落非流式（nil 语义同缺省）。
- **事件面**：逐片出 `agent.content_delta`。联合提交形态（standalone / cluster）下**只即时广播、不落事件行**——增量是观测面不是状态面，落库会污染状态面并打破「一轮四事件」那条判据。
- **背压**：广播非阻塞（订阅方缓冲满则丢弃并计数）⇒ 宿主 SSE 写慢不反压模型流。

形态取舍与推导见 [ADR-0009](docs/adr/ADR-0009-流式接缝走-push-回调加框架归并器.md)。

## 恢复语义（本层的要点）

- 会话历史整体落 checkpoint 快照；进程死在任意两个提交点之间，恢复出来的历史**要么完整要么没有这一段**（回填与提交在同一段顺序代码里）。
- 不完整历史（assistant 请求了工具但结果缺失）= 外部篡改/实现漂移，**fail-closed 报错，不猜**。
- 工具副作用的幂等键 = 编排侧铸造的 `toolCallID`：恢复后模型重放同一调用，副作用闸判 `replayed`——**执行体不会被再次调用**（`agentloop` 与 `runtime` 测试里都有「施加次数仍为 1」的断言）。
- 跨副本接管这类场景要更硬的保证时，宿主可声明业务幂等键 `pipeline.Tool.IdempotencyKey`（如订单号）——键由业务语义决定，不再指望模型复述同一个 ID。
- 结果未知（远端是否生效无法确认）显式上抛为 `res.Uncertain`，**禁止盲目重试**。

## 保留与归档（执行历史）

执行历史会长大 ⇒ 必须有**保留期**。本仓给的是**判据**（可机械执行：具体字段 +
判定条件）与**出口形态**（按游标批量导出 + 清理），什么时候开、开多久、归档桶
在哪由宿主决定。判据全文见 [docs/RETENTION.md](docs/RETENTION.md)。

- **三类面**：事件（会话终态后 N 天可归档）、快照（终态后随会话归档）、任务行（终态后 N 天可清理）。归档出口在 `pgstore/archive.go`：按游标批量导出（游标单调不减，与 eventbus 的尾随游标同款）→ 落墓碑 → 推进游标；清理只删「已导出 ∧ 终态 ∧ 已过保留期 ∧ 不属于活跃运行」的行。
- **不物理消失**：删除走**墓碑或归档桶**——行被清掉，内容留一份可回查的墓碑（`pgref_archive_tombstone`），对账、复盘、争议回查都靠它。
- **事件面额外一道闸**：事件流是「无空洞推进」的流，删掉未被消费的帧就是**静默丢帧** ⇒ 事件行的清理必须落在**安全压缩点**（所有尾随消费者的最小游标）之下；没有登记消费者 ⇒ 一行都不清（fail-closed）。
- **产物 GC（血缘感知）**：产物可回收 ⟺ 引用它的运行/会话**全部终态且已归档**；且要沿血缘走一遍下游闭包——下游还活着就删输入，等于制造悬空引用。判据与可达性检查参考实现见 `artifactstore/gc.go`，墓碑面参考实现见 `artifactstore/localfs/localfs.go`（墓碑化后读面报 `ErrNotFound`，不假装还在；登记信息仍可回查）。
- **默认不开启**：归档出口与 GC 由宿主**显式装配**才生效；未装配 ⇒ 一行都不删、没有任何表被写（全仓行为逐字不变）。

## 包

| 包 | 职责 |
|---|---|
| `chat` | 供应商中立的模型窄接口（`chat.Model` 接缝判据不变）+ 中立消息类型的**别名接缝层**——数据面定义单源 `oagentkit/agent/msg`（ADR-0021 修订 ADR-0003/0009 类型面归属，agent#193） |
| `pipeline` | 工具注册与副作用施加（幂等键/资源/重试安全性映射） |
| `agentloop` | 可恢复回合循环（预算守卫 + 检查点 + 事件） |
| `adjudicate` | 副作用未知态的周期裁决（证据回查 → 三态判定 → 落裁决；#1） |
| `storage` | 存储判据面（Provider 契约 + 内存实现；**零驱动边**——纯判据包不带数据库驱动，见 #10） |
| `storage/sqlitestore` | standalone 形态的 SQLite Provider 绑定（**驱动边只在这一包**：modernc 驱动不进 `storage` 纯判据包） |
| `sqliteadapter` | SQLite（WAL）参考实现：11 面统一门面（自 kernel 迁入，判据套件同源） |
| `pgstore` | PostgreSQL 参考实现：11 面统一门面 + 执行机类型化能力声明/`runner.Select`/`SelectFair` 加权公平 + 任务租约 oracle（配额回收）+ SIGKILL 故障恢复 e2e（自 kernel 迁入） |
| `runtime` | 模板装配（embedded / standalone） |
| `workflow` | 定步流程执行器装配（Graph/Node + kernel `checkpoint.BuildPlan` 续跑 + 变量引用 + Human Gate + K-03 产物摘要失效（`ArtifactBinder` → `sop.Invalidate`，上游覆盖则下游重跑、并行分支保留）+ 人工闸工作区策略（`GateWorkspace`：挂起 Suspend / 决策前 Reattach，接 R-03）；力学组合 `oekit/workflow`，ADR-0014）。滚动升级兼容矩阵与兼容纪律清单见 `docs/UPGRADE-MATRIX.md` |
| `workspace` | Workspace 生命周期装配（五类作用域 + 环境指纹复用 + Attach 代次 + 租约 + 快照修订 + TTL 回收；复用 `containerbackend` 驻留面，身份/冲突判据归 kernel `artifact`/`worktree`，ADR-0016） |
| `control` | 会话控制面（kernel `controlplane` 九类指令 + 能力协商 + 双条件 CAS 单赢家 + 会话队列 + 安全点 Pause/Resume/Cancel/Steer/Queue；持久化 Store 支持重启恢复，ADR-0017） |
| `profile` | Agent Execution Profile 契约与装配（版本化声明 + 工作区/权限一致性 + 凭证只引用 + K-05 能力匹配 + 输出 schema 终答校验；一份 `Settings` 喂 Runtime/SessionOptions/Cluster/Remote，ADR-0018） |
| `preset` | 五形态标准装配（ADR-004 (a) 路径：Simple/ReAct/Workflow 步骤/MultiAgent/Longrunning——真装配非转发，与 `examples/` 五形态样例互为锚） |
| `cluster` | 多副本模板装配（PG + worker 池：认领/租约/接管代次、跨副本事件面；远程执行机类型化能力匹配 + Journal 接管对账闸 + QuotaStore 预占/周期回收 + DeltaBridge 增量补读 + SSE 增量推送参考传输（deltapush，断线降级游标补读）） |
| `observe` | eventbus → 宿主回调（薄转发，不 Interpret 语义） |
| `trace` | Trace 读模型：Session/Run/{Turn→ToolCall ｜ Step→Attempt} 层级 + 执行体/机器身份 + 产物/审批/交接/成本投影 + 九问 `Answer` 与成本归因（#42/#87） |
| `containerbackend` | 容器执行后端参考实现（Docker / K8s Job / OpenSandbox）——**宿主抄它，不 import 它** |
| `externalharness` | 外部 Coding Harness 执行装配面（kernel `delegate.Executor` 契约）：Adapter 描述命令/协议，Executor 做进程组托管、超时/取消/截断归并与结果三轴校验；started/finished 生命周期回调、执行器/机器身份、可选 Token 用量解析（UsageReporter；不进入 agentloop，ADR-0010）。接入指南与版本兼容矩阵见 `docs/EXTERNAL-HARNESS.md`；滚动升级与协议降级纪律见 `docs/UPGRADE-MATRIX.md` |
| `externalharness/container` | 外部 Harness 的容器执行后端装配（`Runner` 接口 + `containerbackend.SessionBackend`）：argv 跑进驻留环境，超时/取消/截断仍按进程事实覆盖；镜像/挂载/预算由宿主 Spec 工厂给 |
| `artifactstore` | 产物存储 SPI：契约类型全部复用 kernel `artifact`（不可变引用 / 读前摘要校验 / 陈旧拒收 / 血缘双向查询）；本包只定义「存储必须兑现什么」，不存内容判据、不发布事件 |
| `artifactstore/localfs` | 本地文件系统参考适配器（临时目录 + 原子改名、ID 按 sha256 分片；ID 本身不进路径）；单机形态，不承诺对象存储语义 |
| `artifactstore/artifactstoretest` | 产物存储 SPI 的共享契约套件（适配器接入即验收；含并发写与篡改内容负向用例，硬失败不跳过） |
| `artifactstore/s3` | 对象存储适配器（**嵌套模块**——AWS SDK 边只在这里，主 module 零对象存储 SDK；条件创建 `If-None-Match: *` 判不可变，真 minio 跑同一份契约套件：`make artifact-s3-e2e`） |
| `bridge/llmchat` | 家族钦定适配器：`oagentkit/llm`（eino 栈）→ `chat.Model`（**嵌套模块**——LLM SDK 边只在 bridge 内，主 module 零 LLM SDK import 的声明面不变） |
| `bridge/einotool` | 家族钦定适配器：eino `tool.InvokableTool` → `pipeline.Tool`（副作用闸字段不猜，宿主按业务补） |
| `agentiface` | 三入口 → `oagentkit/agent/iface` 窄接口适配器（agentloop / contract 边界两形态；agent#174——接口本体在 Agent 层，只有装配层能同时看见三套语义） |

## 判据的归属（不发明第二套）

存储判据全部来自 kernel 契约，本仓**不另写一套**：

- `storage` 的内存、`sqliteadapter`、`pgstore` 三个副作用闸实现都跑 kernel 的 `sidetest` 共享契约套件（33 子测试，含带凭据裁决）；PG 上另有 SIGKILL 故障恢复 e2e（integration CI）；
- `pgstore/` / `sqliteadapter/` 对 kernel 的 import 落在**封闭集合**内：生产代码只碰契约面（`checkpoint` `controlplane` `eventbus` `invocation` `runner` `scheduling` `sideeffect` `taskboard` `tenant`），测试代码额外碰 kernel 的判据套件面（[ADR-0020](docs/adr/ADR-0020-kernel契约面清单随包面扩张修订.md)）；清单与实际 import 面由脚本双向对账，越界与清单过时都红；
- 内存快照存取的单调/拒零序号判据移植自 kernel `examples/reference-runtime`（MIT、同作者）；
- 恢复语义由 `agentloop` / `runtime` 的端到端用例钉住；
- cluster 模板的判据同样来自 kernel（`taskboard` 抢占/租约/接管代次、`sideeffect` 幂等闸、`roundguard` 预算、`eventbus` 事件面）——本仓只做接线，证据在真 PG 集成用例里；
- `roundguard` 自 v0.77.0 起上抛 `github.com/oagentkit/agent/roundguard`（归属评测 2026-11-26：单 agent 循环判据，与编排无关）。

## 执行后端（containerbackend 参考实现）

工具命令跑在哪：`containerbackend` 是任务式执行后端（按镜像 + 参数跑作业）的**参考实现**，三份都逐字实现 kernel 的 `backend.Backend` 契约、**容器后端这三份实现只用标准库 `net/http`、不引入任何外部模块**——Docker（`docker.go`）、Kubernetes Job（`k8sjob.go`）、OpenSandbox（`opensandbox.go`，沙箱服务形态）。分工照旧：**宿主抄它，不 import 它**（[ADR-0006](docs/adr/ADR-0006-容器后端是参考实现.md)）；生命周期 Experimental，随契约与真实引擎形态演进，不承诺兼容。

```go
var reg backend.Registry
_ = reg.Register(containerbackend.NewDocker())      // 容器隔离档（network=none）
_ = reg.Register(containerbackend.NewK8sJob())      // 集群内容器隔离档（NetworkPolicy）
_ = reg.Register(containerbackend.NewOpenSandbox()) // 沙箱服务档（容器/虚机档，宿主按部署形态签字）
b, err := reg.Resolve(backend.Spec{MinIsolation: backend.IsolationContainer, ...})
```

升级边界：照抄改造比锁版本稳（Experimental 不在兼容承诺内）。两条实现侧前提——K8s Job 的禁网档要 CNI 实现 NetworkPolicy（声明面门禁 + 出站探测，`k8sjobegress.go`）；OpenSandbox 的 argv 形态要 execd `release-1.2.x+`（v1.1.0 把 command 标 required 会 400，部署侧改 `execd_image` 即可）。真服务验收（线上契约的字节形态没有替身可证）：`make osb-e2e`，登记面见 kernel 的 `docs/acceptance-paths.yaml`。

会话驻留面（issue #66，Experimental since v0.11.0）：与一步式 Exec 并存的可选面——`Create(Spec) → Exec(call) → Destroy` 三段分立生命周期，交互式命令序列（shell 会话、工作目录/依赖/私有 home 状态）随驻留环境跨调用延续。三后端各自适配：Docker=保活容器 + exec 子资源进同一容器；K8s=保活 Pod + apiserver exec 子资源（websocket v4 通道，kubectl 同款线上契约）；OpenSandbox=原生沙箱会话。判据面与一步式逐字同源：`backend.Result` 两层失败判据、`backend.Job.Validate` 词表、ExecutionID 幂等对账复用现有机制（确定性派生名 + 标签核对）、驻留对象 TTL 沿用 OpenSandbox 沙箱 TTL 形状（缺省 3600s / 下限 60s / 泄漏兜底不是预算）。面是可选接口（类型断言问询，与 kernel 的 EgressEnforcer/Capable 同一形状），契约与文档见 `session.go`：

```go
sb, ok := any(b).(containerbackend.SessionBackend) // 实现即声明；没有 ⇒ 走一步式
sess, _ := sb.Create(ctx, containerbackend.SessionSpec{Image: "img@sha256:…", ExecutionID: "run-1"})
res, _ := sess.Exec(ctx, containerbackend.SessionCall{CallID: "call-1", Args: []string{"bash", "-lc", "cd /w && make"}})
_ = sess.Destroy(ctx)
```

工作空间生命周期（issue #82，Experimental since v0.14.0）：在驻留面之上补「资源语义」——五类作用域（task/run/session/shared-readonly/isolated-writable）、环境指纹复用、Attach 归属与代次校验、可写区冲突拒绝、TTL 回收、kernel `artifact.Manifest` 快照修订。多副本用「存储版本 + 记录代次」双条件 CAS 与可写租约保证同一工作区只有一个写者；凭证只以 `CredentialRef` 出现，由宿主解析器在创建时注入，不落记录。生命周期与推导见 [ADR-0016](docs/adr/ADR-0016-Workspace生命周期装配与多副本归属.md)，契约与边界见 `workspace/doc.go`。

```go
mgr, _ := workspace.New(sb, workspace.NewMemStore(), workspace.WithSnapshotter(snap))
h, _ := mgr.Prepare(ctx, workspace.Spec{
    ID: "run-1/workspace", Scope: workspace.ScopeRun, Owner: "run-1", Executor: "worker-1",
    Image: "img@sha256:…", Writable: []string{"out/"},
})
res, _ := h.Exec(ctx, containerbackend.SessionCall{Args: []string{"bash", "-lc", "cd /w && make"}})
man, rev, _ := h.Snapshot(ctx) // kernel artifact.Manifest + 递增 WorkspaceRevision
_ = h.Destroy(ctx)
```

会话控制面（issue #81，Experimental since v0.14.0）：在回合循环的安全点（已提交快照的步骤边界）消费 Pause/Resume/Cancel/Steer/Queue。指令判据全部来自 kernel `controlplane`（能力协商 + `Decide` 固定裁决次序）；本仓补「持久化 + 存储版本/运行代次双条件 CAS + 单赢家 + 会话队列 + 重启恢复」。暂停是控制面事实，checkpoint 留 `running` 安全点并写 `control_paused`；Steer/Queue 用快照 `control_consumed` 集合保恰一次注入；集群暂停任务归还而不完成，重新认领走 `Loop.Resume`。推导与边界见 [ADR-0017](docs/adr/ADR-0017-会话控制面装配与安全点收敛.md)。

```go
fs, _ := control.OpenFile("/var/lib/agent/control.json")
ctrl, _ := control.New(fs)
ctrl.Declare(ctx, "sess-1", controlplane.FullCommandSupport())
dec, _ := ctrl.Submit(ctx, control.Request{
    Command: controlplane.Command{ID: "pause-1", Type: controlplane.ActionPause,
        Target: controlplane.CommandTarget{RunID: "sess-1"}, ExpectedGeneration: 1,
        Operator: "ops", Basis: "方案需要修改"},
}, control.SubmitOptions{})
// 运行在安全点收敛：Result.Paused=true；恢复：
st, _ := sess.ControlState(ctx)
dec, res, _ := sess.Resume(ctx, "resume-1", st.Epoch, "ops", "继续")
```

执行 Profile（issue #85，Experimental since v0.14.0）：把「执行体类型、工作区/权限、凭证引用、预算、输出契约、能力要求」收成一份版本化声明；Model/Tools/Observer 等 Go 函数值仍由宿主注入。能力匹配复用 K-05 `runner.Match`（缺能力/隔离不足/配额不足/亲和冲突原样带回），凭证只以引用出现（解析值只在 `Settings.CredentialEnv`），输出 schema 在终答面校验（不合规不落 succeeded）。一份 `Settings` 同时喂 Runtime / SessionOptions / Cluster / Remote。推导与边界见 [ADR-0018](docs/adr/ADR-0018-Agent-Execution-Profile契约与装配.md)。

```go
settings, _ := profile.Binding{
    Profile: p, Descriptor: desc, Available: capacity,
    Schemas: schemas, Credentials: creds,
}.Resolve(ctx)
rt, _ := runtime.NewEmbedded(runtime.Config{
    Model: model, Tools: tools,
    Budget: settings.Budget, OutputValidator: settings.OutputValidator(),
})
```

跨执行模型 Trace（issue #87，Experimental）：同一 Session→Run 读面同时承载原生 Loop 的 Turn→ToolCall、Workflow 的 Step→Attempt、外部执行器的 `execution_result`；执行体/机器身份由事件载荷 `executor`/`machine` 带入（Worker 所有权/接管代次仍在 taskboard）。产物 `artifact_registered`、审批挂起、交接 `handoff_receipt`、成本 `cost_recorded`（保留维度 executor/attempt/step）都投影进层级；未上报用量分 `UnknownTurns`/`UnknownExecutions` 两轴，聚合不补零。九问一次取齐用 `Collector.Answer`，成本归因用 `CostBy`。

```go
ans, _ := collector.Answer(sessionID, runID)
// ans.Executor / ans.Machine / ans.SelectionReason / ans.Usage /
// ans.Artifacts / ans.Handoffs / ans.Approvals / ans.Error / ans.Recoverable
byExecutor := collector.CostBy(sessionID, runID, trace.DimensionExecutor, trace.DimensionStep)
```

远程执行机能力匹配（issue #86 第一切片）：机器登记面可带 K-05 `runner.Descriptor`（能力/隔离/区域/工作区/控制指令/容量），`pgstore.MachineStore.Select` 用 `runner.Select` 做确定性可行选择；拉取式执行机用宿主 `Requirements(task)` + `runner.Match` 在认领前过滤不匹配任务；失联接管前由 `ReconcileTakeover` 对账闸决定是否接管（false/error fail-closed）。taskboard 与租约判据不变，配额/FairPicker 记账仍归宿主。推导见 [ADR-0019](docs/adr/ADR-0019-执行机能力声明与拉取式匹配.md)。

```go
machines, _ := pgstore.NewMachineStore(pool)
machines.Register(ctx, "gpu-1", pgstore.MachineInfo{MaxConcurrent: 2, Descriptor: &gpuDesc}, ttl)
m, err := machines.Select(ctx, runner.Requirements{
    Capabilities: []delegate.Capability{"gpu"},
    MinIsolation: backend.IsolationContainer,
})
```

## 执行模型（Loop 与 Workflow 分立）

两种执行模型**分立**，边界判据是**谁决定下一步**：Loop 的下一步由模型定（自主决策），Workflow 的下一步由依赖图定（确定性流程）——不压成一个执行模型。共享的是 Run / Step / Checkpoint / Event / Cancellation 语义与读面，不是控制流抽象；判据仍全部来自 kernel。家族组合规则：定步流程力学组合 `oekit/workflow`、Multi-Agent 拓扑守卫组合 `oagentkit/agent/dispatch`，本仓不自造流程引擎与拓扑守卫；工具副作用换执行模型不换闸。

**Pipeline 执行模型已落地（runtime#80）**：包名 `workflow`——`pipeline` 仍是工具注册与副作用施加，两个面不再同名两义。`workflow` 只做身份/生命周期/持久化/变量/组合：续跑与依赖级联用 kernel `checkpoint.BuildPlan`，跨副本陈旧结果由 `StoreCAS` 拒绝，已终结运行不自动重开（显式 `Reopen` / `Rerun`）；运行快照同时绑定 kernel `sop` 的 Definition/Version/Digest——换图或同名版本内容变化一律 `sop.ErrVersionMismatch`，在跑实例按原版本恢复；控制流力学组合 `oekit/workflow`（Pipe / Parallel / Async / Switch）。

**Human Gate（runtime#84）**：节点级挂起/恢复，决策令牌 = `节点ID#尝试号`；`Resume` 批准/拒绝、`ReturnTo` 退回指定节点（级联重跑）、`Gate.Timeout` 超时转 `expired`；批准绑定挂起时的**输入摘要**（走 kernel `artifact.Digest`，输入变了拒绝恢复 `ErrGateInputChanged`）。集群形态的挂起/审批见上一节。

```go
g, err := workflow.NewGraph(
    workflow.ScriptNode("extract", extract),
    workflow.AgentNode("summary", summaryPrompt, func(ctx context.Context, prompt string) (string, error) {
        res, err := session.Run(ctx, prompt) // 步骤内跑 agentloop 回合链
        if err != nil { return "", err }
        return res.Final, nil
    }, workflow.WithInputs(map[string]workflow.Binding{
        "qty": workflow.BindTyped("extract", "qty", workflow.TypeNumber),
    })),
)
eng, err := workflow.New(workflow.Config{Store: store.Checkpoints()}, g)
res, err := eng.Run(ctx, "run-1", workflow.Values{"order": workflow.String(raw)})
// res.Status / res.Steps / res.Outputs；挂起时 res.PendingToken → eng.Resume(...)
```

推导与拒收面见 [ADR-0010](docs/adr/ADR-0010-执行接口两模型分立共享语义不成模型.md) 与 [ADR-0014](docs/adr/ADR-0014-定步执行器装配与workflow命名裁决.md)；真实样例 `examples/workflow`。
共享语义（Run / Step / Checkpoint / Event / Cancellation 语义与读面）逐项的双面**对照矩阵**——哪些两侧同款、哪些显式分立及其边界——见 [共享语义对照矩阵](docs/SHARED-SEMANTICS.md)（登记的 file:line 与用例名由 `scripts/check-shared-semantics.sh` 机核）。

## 运行时可观测（Trace）

事件是真相，`trace` 包只做投影（不落库、不改事件面）：`trace.NewCollector()` 挂到任意 Observer 注入面（`runtime.Config.Observer` / `SessionOptions.Observer` / `cluster.Config.Observer`），得到 **Session → Run → {Turn → ToolCall | Step → Attempt}** 层级，并回答运营八问——多少次 Run、多少 Turn、最慢工具调用、哪次模型调用失败（轮次+原因）、哪个 Worker 接管（走 `cluster.Board()`，任务板判据面）、为什么暂停、为什么 failed、Token 聚合。Step 层带 kind / executor / 人工闸令牌 / 被审批输入摘要；用量按「已上报合计 + 未上报轮次数」两轴读（`UsageSummary`，未上报不补零）。`run_id` 由 agentloop 每次执行铸造并注进每个事件 payload（`Result.RunID` 同源可对账）；计量走 `chat.ChatResponse.Usage` 随轮事件出面。包文档有八问 → 查询的逐条映射与用例（`trace/trace_test.go`）。事件命名法与词表单源的裁决（snake_case 为法 / `agent.*` 冻结 / run 身份走载荷键 / worker 身份留任务板）见 [ADR-0011](docs/adr/ADR-0011-事件命名法与-trace-身份面裁决.md)。

## 模型与工具的接缝（钦定适配器）

宿主有两条接入路径：**直接实现** `chat.Model` / `pipeline.Tool`（供应商中立，本仓不 import 任何 SDK——ADR-0001/0003），或**经 bridge 嵌套模块**复用 eino 生态（llm 降级链/预算、既有 eino 工具一族接入）。bridge 在独立 go.mod 里，不用它的宿主依赖图里没有 llm/eino。

## 运行

```bash
go test ./... -count=1     # 全量测试（含 kernel 契约套件在内存与 SQLite 上的两遍）
CGO_ENABLED=0 go run ./examples/embedded-demo    # 中断→恢复，副作用不重放
CGO_ENABLED=0 go run ./examples/standalone-demo  # SQLite 跨进程续跑
CGO_ENABLED=0 go run ./examples/external-harness # 多引擎委派（sh + python3，离线）
CGO_ENABLED=0 go run ./examples/workflow         # 定步执行器：并行汇聚 + 条件分支 + Agent 步骤
GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/postgres go test ./cluster -count=1   # cluster 高可用用例（真 PG）
GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/postgres go test ./workflow -count=1  # workflow 真 PG（陈旧结果拒绝 + Gate 并发恢复）
```

## 许可证

MIT（与 goagent-kernel 一致）。
