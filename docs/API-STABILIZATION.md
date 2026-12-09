# API 稳定化路线与 1.0-RC（runtime#183）

> 口径书：分级语义沿用 org 级判据（matrix-tools ADR-002 与 kernel
> docs/api-compat.md——四类 breaking 定义与三级承诺**不另写一份**）。
> 本文件补 org 口径没有回答的三件事：**一个包什么时候、按什么判据升
> Stable**；**1.0-RC 冻结什么**（包面/符号面/数据面三档）；**Deprecated
> 怎么退役**。声明面仍是 `api-lifecycle.yaml`（机器对账），本文件是
> 晋级路线与冻结清单，两者不漂的判据见 §5。

## 1. Stable 晋级判据（全部满足才可晋级；缺一即暂缓）

| # | 判据 | 机械形态 |
|---|---|---|
| P1 | **语义收敛**：≥ 2 个次版本窗口内无四类 breaking（org 口径的定义） | 逐包扫 CHANGELOG 的 BREAKING 段 + git tag 间 diff 的导出面比对（晋级评审时执行，结论写进该包的 yaml `reason`） |
| P2 | **契约套件覆盖核心判据**：包的对外契约有共享契约套件钉住（套件 = 可被第三方实现接入复跑的判据，不是单实现自测） | 套件挂接事实可查：`artifactstoretest.Run`（artifactstore 三实现）、kernel `boardtest`（pgstore/sqliteadapter 板面）、kernel `sidetest`（sideeffect 存储）、kernel `ownership` 契约测试 |
| P3 | **真实消费面 ≥ 2**：除本仓示例外有 ≥ 2 个真实消费方（本仓其他包 / cluster 装配 / 宿主接入记录） | 消费方 import 图（archcheck 依赖拓扑）+ 宿主接入记录 |
| P4 | **定级理由改写为承诺面**：yaml `reason` 从「演进中」改为「承诺 X 允许 Y」——理由本身是承诺的锚点 | yaml 评审（改 reason 的 commit 必须引用本判据编号） |

**晋级流程**：改 yaml（level + reason + since 不变）→ 包注释同步 →
CHANGELOG 兼容声明段 → 门禁绿（api-lifecycle 对账 + 新增的 Stable 禁改判据）。

**暂缓不是惩罚**：0.x 阶段 Experimental 的演进自由是刻意的（org 约定）；
晋级判据回答的是「什么时候可以承诺」，不是「什么时候必须承诺」。

## 2. 现有 40 包评估（2026-12-09，对照 §1 判据逐包）

### 首批 Stable 候选（满足 P2/P3，晋级前须过 P1 时间窗核验）

| 包 | P2 契约套件 | P3 消费面 | 结论 |
|---|---|---|---|
| `artifactstore`（SPI 本体） | ✅ artifactstoretest（localfs/s3 双实现接入） | ✅ workflow.ArtifactBinder / trace / 宿主登记面 | **候选**——SPI 契约自 v0.12.0 起语义未破（P1 待核验）；localfs/s3 实现包随 SPI 同步晋级 |
| `storage`（判据面） | ✅ Provider 契约由 sqlitestore/pgstore 双实现 + joint 契约测试钉住 | ✅ runtime/cluster 双消费 | **候选**——纯判据包（无驱动边），面窄 |
| `sqliteadapter` / `pgstore` | ✅ kernel boardtest 共享契约套件（pgstore/sqliteadapter 同判据） | ✅ cluster/runtime/所有权闸 | **候选**——参考实现随其消费的 kernel 契约稳定后晋级；PG 面的 schema 兼容承诺进数据面冻结（§3） |

### 暂缓（每条给不晋级理由）

| 包 | 理由（对照判据） |
|---|---|
| `workflow` | P1 不满足：runtime#172/#182 波次仍在 additive 扩面（RunOwner/facade）；语义收敛窗口未起算。P2/P3 已备（三存储形态同一套用例 + facade 消费）——**下一个晋级窗口的第一候选** |
| `agentloop` | 同上：控制面/审批面仍在 additive 演进（runtime#81 系列） |
| `cluster` | ReadyBatch / 租户配额 / 公平消费刚落地（#173/#179），语义收敛窗口未起算 |
| `runtime` | Facade 面（#182）刚落；Loop 面稳定但包级定级以最活跃面计 |
| `trace` | 读面投影随事件词表演进（#87 系列）；九问语义尚未冻结 |
| `externalharness` | 六维度矩阵仍有 ⛔ 格（#174：Claude/OpenCode 未验证）；纸面缺口未闭环前不承诺 |
| `control` / `workspace` / `artifactstore/localfs` 之外的容器面 | 面窄、消费方 1（装配内部），P3 不满足 |
| `chat` / `pipeline` / `observe` / `preset` / `profile` / `agentiface` | 判据已收编 kernel/envx 单源件（如 convert 家族、envx），本仓侧多为薄装配——薄装配包的稳定性由其上游判据件决定，自身晋级无增益 |
| `bridge/*`（eino 系） | eino 上游重仓，接口随上游动 |
| `containerbackend` | k8s 沙箱后端仍在演进（#418 系列）；出站禁网判据要真集群复验 |
| `examples/*`（9 包） | 示例不承诺（教学面）；1.0 冻结清单（§3）明确排除 examples |
| `internal/*` | 不对外（Go internal 机制已是边界），永不进冻结清单 |

**首批晋级动作**（晋级窗口开启时）：`artifactstore` + `storage` +
`pgstore` + `sqliteadapter` 过 P1 核验 → 四包一起改 yaml（同一次评审，
理由互相引用）；其余包按「下一个收敛窗口」顺延。

## 3. 1.0-RC 冻结清单（三档）

| 档 | 冻结什么 | 清单形态 | 例外 |
|---|---|---|---|
| **包面** | 哪些包进 1.0 | 本文件 §2「首批候选 + 后续窗口」的并集；**examples/internal 不进** | 新包进 1.0 须走晋级判据（不存在「带病入场」） |
| **符号面** | Stable 包的导出符号清单 | 晋级评审时生成（`go doc -all` 快照入档），此后 Stable 包删改导出符号即门禁红 | additive 不受限（新符号不违约） |
| **数据面** | 跨版本数据兼容：workflow 快照格式（version.go 的兼容纪律）、PG schema（pgstore 迁移全部幂等、ADD COLUMN IF NOT EXISTS 纪律）、事件载荷键（ADR-0011 命名法） | UPGRADE-MATRIX.md（滚动升级兼容矩阵）+ 各包文档既有承诺收拢进一张表 | 数据面破坏 = BREAKING，走 org 兼容流程 |

数据面与包面/符号面**不是同一档判据**：包升 Stable 承诺的是 Go API；
数据面承诺的是「旧数据能被新代码读」——后者由各面自己的兼容测试钉住
（workflow/upgrade_test.go、pgstore 迁移幂等性用例），不随包级定级自动生效。

## 4. 发布判据

**1.0-RC 准入 checklist**（全部满足才发 RC tag）：

- [ ] §2 首批候选完成晋级（yaml level=Stable，reason=承诺面 + 判据编号引用）；
- [ ] §3 符号面快照入档（`docs/api-surface-v1.0.md`，生成物，晋级评审产出）；
- [ ] §3 数据面三件兼容测试全绿（workflow 快照往返、pgstore 迁移幂等、事件载荷键回归）；
- [ ] 升级矩阵（UPGRADE-MATRIX.md）覆盖最近两个 minor 的滚动升级路径；
- [ ] CHANGELOG 含「1.0 兼容声明」段（承诺范围 = 冻结清单，不夸大）。

**GA 等待窗口**：RC 后**一个 minor 窗口**（≥ 2 周）无 Stable 违约报告
才发 GA——窗口期发现的违约按缺陷处理（回滚或先改级别声明），不静默豁免。

## 5. Deprecated 政策

| 项 | 承诺 |
|---|---|
| 声明形态 | yaml `level: Deprecated` + **必填替代符号**（verifier 已要求非空——替代符号给不出 = 还不是 Deprecated，是死代码，直接删） |
| 删除窗口 | 一个 minor 版本（声明 Deprecated 的 minor + 1 的边界删除）；删除前 CHANGELOG 必须有 BREAKING 段 |
| 门禁 | 替代符号不存在（改名/删除）⇒ api-lifecycle 判据红——「指向的替代品没了」比没有替代品更坏（错误指路） |

> 判据执行体落点：本仓的 api-lifecycle 对账在 org 级 verifier
> （matrix-tools verify_api_lifecycle.py，CI 直调）。替代符号存在性判据
> 属于该 verifier 的扩展项——登记为 matrix-tools 侧跟进（本文件声明政策，
> 执行面归判据主人，不在本仓复制一份）。

## 6. 本文件的机器对账点

- §2 的包清单与 `api-lifecycle.yaml` 的包集一致（对账已由 verifier 管：
  生产包 ↔ 清单双向覆盖）；
- §1/§3/§5 是政策文（不受机器管，改前请手算——与 README「工程底座」
  描述性行同一口径），本节写明这一点，防止「文档说机器管」的误会。
