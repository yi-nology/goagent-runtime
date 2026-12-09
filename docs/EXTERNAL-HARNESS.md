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

## 3. 执行体与适配器一览

| 执行体 | 适配器 | 版本探测 | 结构化任务 | 续跑 | 状态 |
|---|---|---|---|---|---|
| 任意 sh / python3 等本地 CLI | `NewCLI` | `-c echo` / `--version` | 自定 JSON（示例已验） | `unsupported` | ✅ 本仓 `examples/external-harness` + `externalharness.TestTwoExternalExecutorsSameTask` |
| OpenAI Codex CLI | `NewCodex` | `codex --version` | `codex exec --json` JSONL + `--output-schema` | `external_session=` 约束 | ✅ 协议/argv/错误路径有合成 JSONL 用例；真模型调用需宿主凭证，CI 不做 |
| Claude Code | 无（仅健康探测） | `claude --version` | 未验证 | 未验证 | ⛔ **明确阻塞**：协议/版本未验证，不提供纸面支持 |
| OpenCode | 无 | 未验证 | 未验证 | 未验证 | ⛔ **明确阻塞**：同上 |

> 第三种执行体的阻塞是**有意的**：没有真实协议验证就不写适配器，避免
> 「看起来支持、实际跑不通」的纸面矩阵。

## 4. 六维度验收矩阵（runtime #174）

**每个维度 × 每个执行体一格，每格只有两种形态**（由
`scripts/check-harness-matrix.sh` 机械判定，空格即红）：

- 「包名.用例名」形式的指针——该维度有自动化用例钉住，**必须同时标出证据等级**；
- `Unsupported（原因：…）`——该维度当前显式不支持或无法验收，原因写在格内。

**证据等级就是裁决**（本表不写 ✅/⛔，免得「纸面支持」混进来）：

| 等级 | 含义 | 算不算过了真机 |
|---|---|---|
| 真二进制 | 用例把**外部**二进制真跑起来（sh / python3 / codex / claude） | ✅ 算 |
| 真进程 | 用例把当前测试二进制当被测 Harness 跑（真进程 + 真进程组，被测体不是外部 CLI） | ◐ 半个：进程语义算，协议不算 |
| 凭证真机 | 用例已落码并指向真二进制，但需宿主凭证（`GAK_CODEX_REAL=1`）才跑通——**本仓未核验** | ❌ 未核验 |
| 协议面 | 覆盖 argv / 解析 / 契约，**不跑真二进制**（合成 JSONL、kernel 契约套件） | ❌ 不算 |
| 接缝面 | 覆盖装配接缝（容器 Runner / 控制面），端到端真容器另有其证 | ❌ 不算 |

> **纪律**：真二进制用例在没装二进制（或没凭证）时**显式 skip 并打印起法**；
> skip 不等于「已验证」。没有真二进制证据的格子一律不许升级成 ✅。

<!-- harness-matrix:start -->
| 维度 | 通用 CLI | Codex | Claude Code | OpenCode |
|---|---|---|---|---|
| 执行 | `externalharness.TestTwoExternalExecutorsSameTask`（真二进制：真子进程 sh + python3 跑同一结构化任务，结果三轴 full/known） | `externalharness.TestCodexRealExec`（凭证真机：真二进制 + 真模型调用的结构化任务，三轴 completed/full）+ `externalharness.TestCodexRealBinaryHealth`（真二进制：版本 / 健康探测，免凭证，已在本机真跑通过） | Unsupported（原因：协议未验证 ⇒ 本仓不写适配器 ⇒ 不可执行；真二进制版本 / 健康探测已过 `externalharness.TestClaudeRealBinaryHealth`） | Unsupported（原因：本机无 opencode 真二进制、无协议适配器 ⇒ 不可执行） |
| 流式 | Unsupported（原因：Executor 契约是收口返回，无逐行增量回调面——增量回传归 cluster 的 DeltaSink 面，见分立声明） | `externalharness.TestMatrixStreamingParseJSONL`（协议面：真 codex 事件形状的 JSONL 逐行解析，坏行 ⇒ partial + 坏行可见）+ `externalharness.TestCodexParseCompleted`（协议面：完整 JSONL 解析） | Unsupported（原因：协议未验证 ⇒ 无适配器 ⇒ 无事件流面） | Unsupported（原因：无适配器 ⇒ 无事件流面） |
| 续跑 | `externalharness.TestExecutorConformanceOneShot`（协议面：kernel 共享契约套件 one-shot 形态——不可续跑的执行体必须显式声明 unsupported）+ `externalharness.TestCLIValidateConfig`（协议面：续跑声明非法值被拒） | `externalharness.TestCodexRealResume`（凭证真机：真机验证 `external_session=` 会话贯通）+ `externalharness.TestCodexInvocationResume`（协议面：续跑 argv / 约束构造） | Unsupported（原因：协议未验证 ⇒ 无适配器 ⇒ 无续跑声明面） | Unsupported（原因：无适配器 ⇒ 无续跑声明面） |
| 取消 | `externalharness.TestMatrixCancelGenericCLIPGroup`（真二进制：真 sh 进程组收口可见——脚本派生的 sleep 子进程必须退出，不留孤儿）+ `externalharness.TestCancelStopsRunningAttempt`（真进程：cancelled + partial + 缺失面） | `externalharness.TestCodexRealCancel`（凭证真机：真二进制真进程组取消）+ `externalharness.TestCancelStopsRunningAttempt`（真进程：取消语义属 Executor 面，与执行体无关） | Unsupported（原因：协议未验证 ⇒ 无可取消的真执行体） | Unsupported（原因：无适配器 ⇒ 无可取消的真执行体） |
| 沙箱 | `container.TestRunnerExecutesInSession`（接缝面：argv 跑进容器 Runner 的驻留会话；包路径 externalharness/container；真 Docker 隔离实测见 `containerbackend.TestDockerRealIsolation`） | `externalharness.TestCodexInvocationExec`（协议面：首次执行 argv 固定带 `--sandbox read-only` 档位；容器 Runner × Codex 真机未验证——镜像 + 凭证双前提，无替身可证） | Unsupported（原因：协议未验证 ⇒ 无适配器 ⇒ 无沙箱档位面） | Unsupported（原因：无适配器 ⇒ 无沙箱档位面） |
| 对账 | `externalharness.TestTruncatedOutputCannotBeFull`（真进程：真子进程输出超限被截断 ⇒ partial + 缺失面，不冒充完整成功）+ `externalharness.TestUnparseableOutputBecomesFailed`（真进程：输出不可解析 ⇒ 合成失败结果而非静默成功） | `externalharness.TestCodexParseBadLineDegradesToPartial`（协议面：JSONL 有坏行 ⇒ 完整性降级 partial）+ `externalharness.TestCodexParseOnlyBadLinesIsParseFailure`（协议面：全是坏行 ⇒ 解析失败 ⇒ 合成 partial） | Unsupported（原因：协议未验证 ⇒ 无解析面 ⇒ 无对账面） | Unsupported（原因：无适配器 ⇒ 无对账面） |
<!-- harness-matrix:end -->

> **分立声明（流式格的 Unsupported 不是缺口而是边界）**：Executor 的产出契约是
> 「收口的结构化结果」，逐行增量回调不在契约内——增量回传的承接面是 cluster
> 执行链的 DeltaSink（见 ADR-0010 两模型分立）。要给通用 CLI 加实时流式，先改
> 契约（`externalharness` 的输出面），再改本矩阵——**不许在 Parse 里冒充流式**。

> 矩阵里「真二进制」格目前只有：通用 CLI 的执行格与取消格（sh / python3 真
> 子进程）、Codex 与 Claude Code 的**版本 / 健康探测**格。Codex 的真实模型调用
> 四格（执行 / 续跑 / 取消）用例已落码（`externalharness/matrix_real_test.go`），
> 但需宿主凭证 ⇒ 标「凭证真机」＝**本仓未核验**，不拿 skip 冒充已验证。

## 5. 真机验收的起法（未安装即 skip，不伪造）

真二进制用例**在没装二进制 / 没凭证时显式 skip 并打印起法**，skip 不算「已验证」：

| 目的 | 起法 |
|---|---|
| 跑真二进制健康探测（免凭证） | `GOWORK=off go test ./externalharness/ -run 'RealBinary' -v` |
| 跑 Codex 真实模型调用格（需凭证） | `GAK_CODEX_REAL=1 GOWORK=off go test ./externalharness/ -run 'TestCodexReal' -v`（宿主需已配好 Codex 凭证；CI 不做） |
| 装 Codex | `brew install codex`（或官方安装器）；版本以 `codex --version` 为准 |
| 装 Claude Code | `npm i -g @anthropic-ai/claude-code`；版本以 `claude --version` 为准 |
| 装 OpenCode | 本机**未安装** ⇒ OpenCode 整行保持 Unsupported，不纸面支持 |

- 真二进制健康探测用例：`externalharness.TestCodexRealBinaryHealth`、
  `externalharness.TestClaudeRealBinaryHealth`——两者都只跑版本 / 健康探测，
  **不发模型请求**（健康检查不查登录 / 额度，那是执行期事实）。
- 真实模型调用用例：`externalharness.TestCodexRealExec` / `externalharness.TestCodexRealResume` /
  `externalharness.TestCodexRealCancel`——需要宿主凭证与外网，**本仓 CI 不做**，
  按需在本机按上表触发。

## 6. 宿主接线清单

1. 选 Adapter（通用 CLI 或 Codex），填 `Offer` / `ResumePolicy` / `Build` / `Parse`；
2. `externalharness.New(adapter, externalharness.WithObserver(...), externalharness.WithMachine(...))`
   得到 Executor；
3. 每次执行用存储铸造的 `delegate.ExecutionRef` 调 `Start`；
4. 结果按三轴处置：`Uncertain` 先对账、`partial` 带 `Missing`、`rejected` 与
   `failed` 分开；
5. 观测：`Executor` 的 Finished 事件可经 `trace.FromHarnessEvent` 进九问/成本
   读面（PR #110）。

## 7. 验收证据映射（runtime #79）

| 验收项 | 证据 |
|---|---|
| 六维度 × 四执行体验收矩阵 | 第 4 节矩阵 + `scripts/check-harness-matrix.sh`（逐格判「有指针且标了证据等级」或「显式 Unsupported 带原因」，指针指向的用例必须真实存在） |
| 真实执行验收用例（可离线 / 凭证环境） | `externalharness/matrix_real_test.go`（`externalharness.TestMatrixCancelGenericCLIPGroup` / `externalharness.TestMatrixStreamingParseJSONL` / `externalharness.TestCodexRealExec` / `externalharness.TestCodexRealResume` / `externalharness.TestCodexRealCancel`） |
| 两种真实外部执行体同结构化任务 | `externalharness.TestTwoExternalExecutorsSameTask`（sh + python3，真子进程）；`examples/external-harness` |
| 第三种执行体明确阻塞 | 上表 Claude Code / OpenCode ⛔ |
| 单机 SQLite 重启恢复 | `sqliteadapter` 快照/租约套件 + `control.TestFileStoreRestart`（control） |
| 真 PG 双副本竞争/接管 | `cluster` PG 套件（claim/takeover/approval） |
| 远程失联→接管→对账 | `cluster.TestRemoteTakeoverReconciliationGate` / `cluster.TestJournalTakeoverGate` |
| 陈旧代次拒绝 | taskboard 租约代次 + `workflow.TestStaleReplicaResultRejected`（PG） |
| 取消/超时/部分完成 | `externalharness` 共享套件（`externalharness.TestExecutorConformanceResumable` / `externalharness.TestExecutorConformanceOneShot`，kernel delegatetest 8 场景 + schema 校验） |
| 事件断连补读 | `cluster.DeltaBridge.Read(cursor)`（PR #108） |
| Docker/K8s 隔离实测 | **Docker 真引擎已实测**：`containerbackend.TestDockerRealIsolation`（`GAK_DOCKER_E2E_IMAGE` + `GAK_DOCKER_E2E_ENDPOINT`，network=none 下无 eth0）；K8s 真集群用例存在但本机无 kind/镜像仓库 |
| 凭证隔离/资源回收/Workspace 作用域 | `workspace` 套件（`workspace.TestCredentialsAreRefsNotValues` / `workspace.TestTTLGC` / 五种 scope） |
| 独立发版、零 replace | runtime v0.13.0 + kernel v0.85.0，`go.mod` 无 replace |
| 消费 kernel 共享契约套件 | `delegatetest.Run` 在 `externalharness/executor_test.go` |

> 剩余阻塞只有真实基础设施两项：**宿主凭证下的真实模型调用**（Codex / Claude Code
> 的执行 / 流式 / 续跑 / 取消四格）与 **Docker/K8s 真集群**（本机镜像仓库不可达、
> 无 kind 集群）。其余判据均由上表用例在 `make check` / 真 PG 套件里覆盖。
