---
title: 机器事实（包 × 依赖 × 能力）
---

# 机器事实（包 × 依赖 × 能力）

::: warning 本页由 `site/scripts/gen_reference_pages.mjs` 生成，勿手改
包清单、生产行数与仓外依赖取自**磁盘上的仓**（包目录 / import / go.mod）；
职责优先取自 README「包」表，缺项回落到包文档注释。
每次 `npm run build` 自动重新生成（CI 用 `--check` 判同步）。
要改事实请改源头文件——**手抄一遍就等于多一份会静默失真的真相**。
:::

## 包清单（31 个包）

依赖列只列仓外 import；「无」表示只用标准库与本仓包。
生产行数 = 非测试 .go 文件的非空行数（含注释）。
`examples/` 下是可执行示例，不计入包清单。

| 包 | 生产文件 | 生产行数 | 仓外依赖 | 职责 | 职责来源 |
|---|---|---|---|---|---|
| `adjudicate` | 1 | 239 | `github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 副作用未知态的周期裁决（证据回查 → 三态判定 → 落裁决；#1） | README 包表 |
| `agentiface` | 3 | 169 | `github.com/oagentkit/agent`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 三入口 → `oagentkit/agent/iface` 窄接口适配器（agentloop / contract 边界两形态；agent#174——接口本体在 Agent 层，只有装配层能同时看见三套语义） | README 包表 |
| `agentloop` | 8 | 1820 | `github.com/oagentkit/agent`、`github.com/oagentkit/guardx`、`github.com/oagentkit/promptx`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 可恢复回合循环（预算守卫 + 检查点 + 事件） | README 包表 |
| `artifactstore` | 2 | 423 | `github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 产物存储 SPI：契约类型全部复用 kernel `artifact`（不可变引用 / 读前摘要校验 / 陈旧拒收 / 血缘双向查询）；本包只定义「存储必须兑现什么」，不存内容判据、不发布事件 | README 包表 |
| `artifactstore/artifactstoretest` | 1 | 329 | `github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 产物存储 SPI 的共享契约套件（适配器接入即验收；含并发写与篡改内容负向用例，硬失败不跳过） | README 包表 |
| `artifactstore/localfs` | 1 | 544 | `github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 本地文件系统参考适配器（临时目录 + 原子改名、ID 按 sha256 分片；ID 本身不进路径）；单机形态，不承诺对象存储语义 | README 包表 |
| `artifactstore/s3` | 2 | 525 | `github.com/aws/aws-sdk-go-v2/aws`、`github.com/aws/aws-sdk-go-v2/config`、`github.com/aws/aws-sdk-go-v2/credentials`、`github.com/aws/aws-sdk-go-v2/service/s3`、`github.com/aws/smithy-go`、`github.com/aws/smithy-go/transport/http`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 对象存储适配器（**嵌套模块**——AWS SDK 边只在这里，主 module 零对象存储 SDK；条件创建 `If-None-Match: *` 判不可变，真 minio 跑同一份契约套件：`make artifact-s3-e2e`） | README 包表 |
| `bridge/einochat/convert` | 1 | 90 | `github.com/cloudwego/eino/schema`、`github.com/eino-contrib/jsonschema`、`github.com/oekit/pkg` | 提供 eino↔chat 的**纯形状映射**（消息 / 工具规格 / 工具调用）。 | 包文档注释 |
| `bridge/einotool` | 1 | 76 | `github.com/cloudwego/eino/components/tool`、`github.com/oekit/pkg` | 家族钦定适配器：eino `tool.InvokableTool` → `pipeline.Tool`（副作用闸字段不猜，宿主按业务补） | README 包表 |
| `bridge/llmchat` | 1 | 186 | `github.com/cloudwego/eino/components/model`、`github.com/cloudwego/eino/schema`、`github.com/oagentkit/llm`、`github.com/oekit/pkg` | 家族钦定适配器：`oagentkit/llm`（eino 栈）→ `chat.Model`（**嵌套模块**——LLM SDK 边只在 bridge 内，主 module 零 LLM SDK import 的声明面不变） | README 包表 |
| `chat` | 1 | 81 | `github.com/oagentkit/agent` | 供应商中立的模型窄接口（`chat.Model` 接缝判据不变）+ 中立消息类型的**别名接缝层**——数据面定义单源 `oagentkit/agent/msg`（ADR-0021 修订 ADR-0003/0009 类型面归属，agent#193） | README 包表 |
| `cluster` | 11 | 3006 | `github.com/jackc/pgx/v5`、`github.com/oagentkit/agent`、`github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 多副本模板装配（PG + worker 池：认领/租约/接管代次、跨副本事件面；远程执行机类型化能力匹配 + Journal 接管对账闸 + QuotaStore 预占/周期回收 + DeltaBridge 增量补读 + SSE 增量推送参考传输（deltapush，断线降级游标补读）） | README 包表 |
| `containerbackend` | 23 | 5293 | `github.com/oagentkit/guardx`、`github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 容器执行后端参考实现（Docker / K8s Job / OpenSandbox）——**宿主抄它，不 import 它** | README 包表 |
| `control` | 5 | 838 | `github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 会话控制面（kernel `controlplane` 九类指令 + 能力协商 + 双条件 CAS 单赢家 + 会话队列 + 安全点 Pause/Resume/Cancel/Steer/Queue；持久化 Store 支持重启恢复，ADR-0017） | README 包表 |
| `externalharness` | 9 | 993 | `github.com/oagentkit/tools`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 外部 Coding Harness 执行装配面（kernel `delegate.Executor` 契约）：Adapter 描述命令/协议，Executor 做进程组托管、超时/取消/截断归并与结果三轴校验；started/finished 生命周期回调、执行器/机器身份、可选 Token 用量解析（UsageReporter；不进入 agentloop，ADR-0010）。接入指南与版本兼容矩阵见 `docs/EXTERNAL-HARNESS.md`；滚动升级与协议降级纪律见 `docs/UPGRADE-MATRIX.md` | README 包表 |
| `externalharness/container` | 2 | 192 | `github.com/oagentkit/guardx`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 外部 Harness 的容器执行后端装配（`Runner` 接口 + `containerbackend.SessionBackend`）：argv 跑进驻留环境，超时/取消/截断仍按进程事实覆盖；镜像/挂载/预算由宿主 Spec 工厂给 | README 包表 |
| `internal/casretry` | 1 | 25 | `github.com/oekit/concurrency`、`github.com/oekit/pkg` | —— CAS 竞争重试口径的仓内单源（workspace 与 control 曾各 | 包文档注释 |
| `internal/eventutil` | 1 | 21 | `github.com/yi-nology/goagent-kernel` | —— 进程内 eventbus → Emitter 的共享装配（原 goagent-runtime | 包文档注释 |
| `internal/ident` | 1 | 40 | 无 | —— 身份串与环境变量键值判据的仓内单源（workspace 与 profile | 包文档注释 |
| `observe` | 2 | 77 | `github.com/oagentkit/guardx`、`github.com/oekit/concurrency`、`github.com/yi-nology/goagent-kernel` | eventbus → 宿主回调（薄转发，不 Interpret 语义） | README 包表 |
| `pgstore` | 23 | 5713 | `github.com/jackc/pgx/v5`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | PostgreSQL 参考实现：11 面统一门面 + 执行机类型化能力声明/`runner.Select`/`SelectFair` 加权公平 + 任务租约 oracle（配额回收）+ SIGKILL 故障恢复 e2e（自 kernel 迁入） | README 包表 |
| `pipeline` | 1 | 258 | `github.com/oagentkit/guardx`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 工具注册与副作用施加（幂等键/资源/重试安全性映射） | README 包表 |
| `preset` | 1 | 184 | `github.com/oagentkit/agent`、`github.com/oekit/pkg` | 五形态标准装配（ADR-004 (a) 路径：Simple/ReAct/Workflow 步骤/MultiAgent/Longrunning——真装配非转发，与 `examples/` 五形态样例互为锚） | README 包表 |
| `profile` | 4 | 635 | `github.com/oagentkit/agent`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | Agent Execution Profile 契约与装配（版本化声明 + 工作区/权限一致性 + 凭证只引用 + K-05 能力匹配 + 输出 schema 终答校验；一份 `Settings` 喂 Runtime/SessionOptions/Cluster/Remote，ADR-0018） | README 包表 |
| `runtime` | 3 | 949 | `github.com/jackc/pgx/v5`、`github.com/oagentkit/agent`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 模板装配（embedded / standalone） | README 包表 |
| `sqliteadapter` | 21 | 4173 | `github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel`、`modernc.org/sqlite` | SQLite（WAL）参考实现：11 面统一门面（自 kernel 迁入，判据套件同源） | README 包表 |
| `storage` | 3 | 528 | `github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | 存储判据面（Provider 契约 + 内存实现；**零驱动边**——纯判据包不带数据库驱动，见 #10） | README 包表 |
| `storage/sqlitestore` | 1 | 56 | `github.com/yi-nology/goagent-kernel` | standalone 形态的 SQLite Provider 绑定（**驱动边只在这一包**：modernc 驱动不进 `storage` 纯判据包） | README 包表 |
| `trace` | 3 | 1324 | `github.com/oagentkit/obs`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | Trace 读模型：Session/Run/{Turn→ToolCall ｜ Step→Attempt} 层级 + 执行体/机器身份 + 产物/审批/交接/成本投影 + 九问 `Answer` 与成本归因（#42/#87） | README 包表 |
| `workflow` | 13 | 3400 | `github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/oekit/workflow`、`github.com/yi-nology/goagent-kernel` | 定步流程执行器装配（Graph/Node + kernel `checkpoint.BuildPlan` 续跑 + 变量引用 + Human Gate + K-03 产物摘要失效（`ArtifactBinder` → `sop.Invalidate`，上游覆盖则下游重跑、并行分支保留）+ 人工闸工作区策略（`GateWorkspace`：挂起 Suspend / 决策前 Reattach，接 R-03）；力学组合 `oekit/workflow`，ADR-0014）。滚动升级兼容矩阵与兼容纪律清单见 `docs/UPGRADE-MATRIX.md` | README 包表 |
| `workspace` | 6 | 1693 | `github.com/oagentkit/guardx`、`github.com/oekit/concurrency`、`github.com/oekit/pkg`、`github.com/yi-nology/goagent-kernel` | Workspace 生命周期装配（五类作用域 + 环境指纹复用 + Attach 代次 + 租约 + 快照修订 + TTL 回收；复用 `containerbackend` 驻留面，身份/冲突判据归 kernel `artifact`/`worktree`，ADR-0016） | README 包表 |

## README 包表 ⇄ 磁盘目录（对账）

两处清单若对不上，**站点上就会出现两套互相矛盾的包清单**——这正是本页存在的理由。

| 包 | 在 README「包」表 | 在磁盘 |
|---|---|---|
| `adjudicate` | ✓ | ✓ |
| `agentiface` | ✓ | ✓ |
| `agentloop` | ✓ | ✓ |
| `artifactstore` | ✓ | ✓ |
| `artifactstore/artifactstoretest` | ✓ | ✓ |
| `artifactstore/localfs` | ✓ | ✓ |
| `artifactstore/s3` | ✓ | ✓ |
| `bridge/einochat/convert` | ✗ | ✓ |
| `bridge/einotool` | ✓ | ✓ |
| `bridge/llmchat` | ✓ | ✓ |
| `chat` | ✓ | ✓ |
| `cluster` | ✓ | ✓ |
| `containerbackend` | ✓ | ✓ |
| `control` | ✓ | ✓ |
| `externalharness` | ✓ | ✓ |
| `externalharness/container` | ✓ | ✓ |
| `internal/casretry` | ✗ | ✓ |
| `internal/eventutil` | ✗ | ✓ |
| `internal/ident` | ✗ | ✓ |
| `observe` | ✓ | ✓ |
| `pgstore` | ✓ | ✓ |
| `pipeline` | ✓ | ✓ |
| `preset` | ✓ | ✓ |
| `profile` | ✓ | ✓ |
| `runtime` | ✓ | ✓ |
| `sqliteadapter` | ✓ | ✓ |
| `storage` | ✓ | ✓ |
| `storage/sqlitestore` | ✓ | ✓ |
| `trace` | ✓ | ✓ |
| `workflow` | ✓ | ✓ |
| `workspace` | ✓ | ✓ |

**当前有 4 处对不上**：磁盘有而 README 表没有 → `bridge/einochat/convert`、`internal/casretry`、`internal/eventutil`、`internal/ident`；改完源头文件重跑生成器，本段会自动收口。

## 依赖（go.mod）

直接依赖 11 个，间接依赖 16 个。

| 模块 | 版本 | 直接 / 间接 |
|---|---|---|
| `github.com/jackc/pgx/v5` | `v5.13.0` | 直接 |
| `github.com/oagentkit/agent` | `v0.18.0` | 直接 |
| `github.com/oagentkit/guardx` | `v0.32.0` | 直接 |
| `github.com/oagentkit/obs` | `v0.11.1` | 直接 |
| `github.com/oagentkit/promptx` | `v0.12.0` | 直接 |
| `github.com/oagentkit/tools` | `v0.19.0` | 直接 |
| `github.com/oekit/concurrency` | `v0.45.0` | 直接 |
| `github.com/oekit/pkg` | `v0.76.0` | 直接 |
| `github.com/oekit/workflow` | `v0.11.6` | 直接 |
| `github.com/yi-nology/goagent-kernel` | `v0.95.0` | 直接 |
| `modernc.org/sqlite` | `v1.64.0` | 直接 |
| `github.com/dustin/go-humanize` | `v1.1.0` | 间接 |
| `github.com/google/uuid` | `v1.6.0` | 间接 |
| `github.com/jackc/pgpassfile` | `v1.0.0` | 间接 |
| `github.com/jackc/pgservicefile` | `v0.0.0-20240606120523-5a60cdf6a761` | 间接 |
| `github.com/jackc/puddle/v2` | `v2.2.3` | 间接 |
| `github.com/mattn/go-isatty` | `v0.0.24` | 间接 |
| `github.com/ncruces/go-strftime` | `v1.1.0` | 间接 |
| `github.com/oekit/logx` | `v0.15.1` | 间接 |
| `github.com/remyoudompheng/bigfft` | `v0.0.0-20230129092748-24d4a6f8daec` | 间接 |
| `golang.org/x/sync` | `v0.25.0` | 间接 |
| `golang.org/x/sys` | `v0.50.0` | 间接 |
| `golang.org/x/text` | `v0.44.0` | 间接 |
| `golang.org/x/time` | `v0.16.0` | 间接 |
| `modernc.org/libc` | `v1.80.1` | 间接 |
| `modernc.org/mathutil` | `v1.7.1` | 间接 |
| `modernc.org/memory` | `v1.12.1` | 间接 |

## 底座

| 指标 | 值 |
|---|---|
| 模块路径 | `github.com/yi-nology/goagent-runtime` |
| Go 指令 | `1.27.4` |
| SQLite 驱动 | `modernc.org/sqlite`（纯 Go）⇒ `CGO_ENABLED=0` 可编 |
| 判据归属 | 状态机 / 幂等闸 / 预算 / 恢复 / 抢占接管全部来自 `goagent-kernel`，本仓只做接线 |
