# 外部 Harness 接入指南与版本兼容矩阵

> 面向宿主：把 Codex / Claude Code / OpenCode 一类**外部 Coding Harness** 接进
> `delegate.Executor`，由 runtime 管进程组、超时/取消、结果三轴与 Trace。
> 契约本体在 kernel `delegate`（ADR-0012）；本包只做装配，不定义第二套判据。

## 1. 两种接入形态

| 形态 | 装配 | 适用 |
|---|---|---|
| 通用 CLI | `externalharness.NewCLI(CLIConfig)` | 任意「读 argv、输出结构化文本」的 CLI；Build/Parse 由宿主给 |
| 专用适配 | `externalharness.NewCodex(CodexOptions)` | `codex exec --json`（JSONL 事件流 + `--output-schema`） |

两者都产出 `delegate.Adapter`，再由 `externalharness.New(adapter)` 包成
`delegate.Executor`；`Executor.Start` 负责进程组、超时/取消、stdout 截断与
结果三轴校验（生命周期 / 完整性 / 可知性）。

最小可跑示例：`go run ./examples/external-harness`（sh + python3 两个独立
进程执行体完成同一结构化任务，离线、无模型调用）。

## 2. Adapter 必须兑现的判据

1. **版本与健康探测**：`VersionArgs` 非空；`Health` = 二进制存在 + 版本可解析
   （不检查登录/额度——那是执行期事实）。
2. **能力与续跑声明**：`Offer`（`delegate.Capability` 词表）与
   `ResumePolicy` 显式给出；不支持续跑写 `unsupported`，不许用重跑冒充。
3. **结构化输出自校验**：`Parse` 必须校验自己的协议（JSON/schema），不得宽松
   放行；进程事实（超时/取消/截断）由 Executor 覆盖，Adapter 不得抹掉。
   **协议解析失败钉死为 `partial` + 显式缺失项，不报 `full`**：有事件但有坏行
   ⇒ 完整性降级为 partial 并列出坏行；全是坏行 ⇒ `Parse` 报错，由 Executor
   合成 partial + 缺失面（「不知道产出是否完整」不是「产出完整」）。
4. **身份透传**：`ExecutionRef{Execution, Attempt, Token}` 由调用方铸造；
   `ExternalSession` 只在续跑时带入。

## 3. 版本兼容矩阵（2026-12-07）

| 执行体 | 适配器 | 版本探测 | 结构化任务 | 续跑 | 状态 |
|---|---|---|---|---|---|
| 任意 sh / python3 等本地 CLI | `NewCLI` | `-c echo` / `--version` | 自定 JSON（示例已验） | `unsupported` | ✅ 本仓 `examples/external-harness` + `TestTwoExternalExecutorsSameTask` |
| OpenAI Codex CLI 0.174.0 | `NewCodex` | `codex --version` | `codex exec --json` JSONL + `--output-schema` | `external_session=` 约束 | ✅ 解析/argv/错误路径有合成 JSONL 用例；真模型调用需宿主凭证，CI 不做 |
| Claude Code | 无 | 未验证 | 未验证 | 未验证 | ⛔ **明确阻塞**：协议/版本未验证，不提供纸面支持 |
| OpenCode | 无 | 未验证 | 未验证 | 未验证 | ⛔ **明确阻塞**：同上 |

> 第三种执行体的阻塞是**有意的**：没有真实协议验证就不写适配器，避免
> 「看起来支持、实际跑不通」的纸面矩阵。

## 5. 六维度真实执行验收矩阵（runtime#174）

维度 × 执行体，每格 = **用例名**（可复跑）或 ⛔ + 阻塞理由；未验证格禁止标 ✅。
「凭证环境」= 需要宿主模型凭证（CI 不做真模型调用，本机按需触发）；
未安装对应二进制的机器全部用例显式 skip（写明起法），不伪造「已验证」。

| 维度 | 通用 CLI（真进程，离线） | Codex（真二进制） | Claude Code | OpenCode |
|---|---|---|---|---|
| 执行 | ✅ `TestTwoExternalExecutorsSameTask`（sh + python3 同任务） | ✅ 健康探测 `TestCodexRealBinaryHealth`（免凭证）＋ 真执行 `TestCodexRealExec`（凭证环境） | ⛔ 适配器未落：协议/版本未验证，不提供纸面支持 | ⛔ 同左 |
| 流式（解析面） | ⛔ 契约分立：Executor 收口返回，无逐行回调面（实时增量归 cluster 的 DeltaSink 面，见 ADR-0010 两模型分立） | ✅ 逐行解析含坏行降级 `TestMatrixStreamingParseJSONL` ＋ 合成 JSONL 全套（`codex_test.go`）；真·实时流 ⛔ 同左分立声明 | ⛔ 适配器未落 | ⛔ 同左 |
| 续跑 | ✅ 显式 unsupported（`ResumeUnsupported`；`cli_test.go` 断言不支持不许重跑冒充） | ✅ 约束/argv 合成用例（`codex_test.go`）＋ 真机会话贯通 `TestCodexRealResume`（凭证环境） | ⛔ 适配器未落 | ⛔ 同左 |
| 取消 | ✅ 真进程组收口 `TestMatrixCancelGenericCLIPGroup`（sleep 子进程必须退出） | ✅ `TestCodexRealCancel`（凭证环境；进程事实覆盖解析） | ⛔ 适配器未落 | ⛔ 同左 |
| 沙箱 | ✅ 容器 Runner 契约用例（`container/runner_test.go`，后端接缝注入） | ⛔ 容器 Runner × codex 真机未验证（镜像 + 凭证双前提，无替身可证） | ⛔ 未验证 | ⛔ 未验证 |
| 对账 | ✅ 截断归并（`truncate_test.go`）＋ 进程事实合成失败面（`executor_test.go`：超时/取消/截断一律 partial + 缺失面） | ✅ 合成坏行/截断路径；真机截断 ⛔ 凭证环境 | ⛔ 未验证 | ⛔ 未验证 |

> 分立声明（流式格的 ⛔ 不是缺口而是边界）：Executor 的产出契约是「收口的
> 结构化结果」，逐行增量回调不在契约内——增量回传的承接面是 cluster 执行链
> 的 DeltaSink（`cluster/machine.go`）。要给通用 CLI 加实时流式，先改契约
> （executor.go 的输出面），再改本矩阵——不许在 Parse 里冒充流式。

## 4. 宿主接线清单

1. 选 Adapter（通用 CLI 或 Codex），填 `Offer` / `ResumePolicy` / `Build` / `Parse`；
2. `externalharness.New(adapter, externalharness.WithObserver(...), externalharness.WithMachine(...))`
   得到 Executor；
3. 每次执行用存储铸造的 `delegate.ExecutionRef` 调 `Start`；
4. 结果按三轴处置：`Uncertain` 先对账、`partial` 带 `Missing`、`rejected` 与
   `failed` 分开；
5. 观测：`Executor` 的 Finished 事件可经 `trace.FromHarnessEvent` 进九问/成本
   读面（PR #110）。

## 5. 验收证据映射（runtime #79）

| 验收项 | 证据 |
|---|---|
| 两种真实外部执行体同结构化任务 | `TestTwoExternalExecutorsSameTask`（sh + python3，真子进程）；`examples/external-harness` |
| 第三种执行体明确阻塞 | 上表 Claude Code / OpenCode ⛔ |
| 单机 SQLite 重启恢复 | `sqliteadapter` 快照/租约套件 + `TestFileStoreRestart`（control） |
| 真 PG 双副本竞争/接管 | `cluster` PG 套件（claim/takeover/approval） |
| 远程失联→接管→对账 | `TestRemoteTakeoverReconciliationGate` / `TestJournalTakeoverGate` |
| 陈旧代次拒绝 | taskboard 租约代次 + `TestStaleReplicaResultRejected`（PG） |
| 取消/超时/部分完成 | `externalharness` 共享套件（delegatetest 8 场景 + schema 校验） |
| 事件断连补读 | `cluster.DeltaBridge.Read(cursor)`（PR #108）；长连接推送参考传输 `cluster.DeltaStreamServer/Client`（SSE 先补后推 + 断线自动降级补读，at-least-once 去重，runtime#178）——宿主自建传输的最小判据：补读起点 = 消费方已确认游标；重复投递按（sessionID, 事件 id）幂等去重；游标持久化走 `pgstore.TailCursors` 形态 |
| Docker/K8s 隔离实测 | **Docker 真引擎已实测**：`TestDockerRealIsolation`（`GAK_DOCKER_E2E_IMAGE` + `GAK_DOCKER_E2E_ENDPOINT`，network=none 下无 eth0）；K8s 真集群用例存在但本机无 kind/镜像仓库 |
| 凭证隔离/资源回收/Workspace 作用域 | `workspace` 套件（`TestCredentialsAreRefsNotValues` / `TestTTLGC` / 五种 scope） |
| 独立发版、零 replace | runtime v0.13.0 + kernel v0.85.0，`go.mod` 无 replace |
| 消费 kernel 共享契约套件 | `delegatetest.Run` 在 `externalharness/executor_test.go` |

> 剩余阻塞只有真实基础设施两项：第二个/第三个**真实 Agent CLI**（需要宿主
> 凭证与协议验证）与 **Docker/K8s 真集群**（本机镜像仓库不可达、无 kind 集群）。
> 其余判据均由上表用例在 `make check` / 真 PG 套件里覆盖。