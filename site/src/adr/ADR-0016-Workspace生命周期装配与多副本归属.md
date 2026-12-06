---
title: ADR-0016 · Workspace 生命周期装配与多副本归属
description: 工作空间是会话驻留面之上的资源装配——五类作用域各有显式判据，Prepare 按环境指纹幂等复用、Attach 校验归属与代次，快照产出 kernel 修订/清单，多副本靠「存储版本 + 记录代次」CAS 与租约保证同一工作区只有一个写者。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳（Accepted） |
| **日期** | 2026-12-07（runtime#82） |
| **背景** | `containerbackend` 在 runtime#66 交付了会话驻留面（`Create → Exec → Destroy`），但它只回答「同一环境能否跨调用延续」。宿主真正需要的是工作空间资源：这个环境属于谁、作用域多大、何时复用、何时快照、何时回收。没有这层资源语义，宿主只能把 Session 当 Workspace 用，把作用域、归属、回收与快照各自重写一遍；重写出来的判据彼此不一致时，报告里只有「各自成功」。同时 K-04（`artifact.WorkspaceRef/WorkspaceRevision/Manifest`）与 `worktree` 已给出可复用的身份/修订/冲突判据，缺的是装配。 |
| **决策** | ① **Workspace 是会话驻留面之上的资源装配，不是新容器系统**：`workspace.Manager` 只接一个宿主选好的 `containerbackend.SessionBackend`（`Create` 面），不按 scope 选后端、不做调度。② **五类作用域显式判据**：task/run/session/shared-readonly/isolated-writable；共享只读的可写区必须为空且所有挂载只读，隔离可写必须有可写区，且所有带可写声明的工作区之间用 kernel `worktree.New` + `Plan.Conflicts` 判**可写区重叠**（声明自检也由 worktree 做，fail-closed）。③ **生命周期四段**：Prepare 幂等（同归属 + 同执行体 + 同环境指纹命中同一驻留环境，指纹 = 作用域/镜像/挂载/凭证引用/环境变量/资源/网络/可写声明；生命周期配置不进指纹）；Attach 必须校验归属与记录代次（0 一律拒）；Reuse 命中走指纹，换环境返回 `ErrSpecConflict` 而不是静默重建；Destroy 幂等但**失败不静默**（后端销毁失败则记录保持活动）。④ **多副本归属用「存储版本 + 记录代次」双条件 CAS + 租约**：Store.View 给出单调版本，CAS 要求版本与记录代次同时成立；可写作用域同时只有一个租约持有者。跨工作区的可写区冲突检查基于同一版本视图，所以并发创建不会双赢。⑤ **凭证只以引用出现**：`CredentialRef` 由宿主注入的 `CredentialResolver` 在创建/Attach 时解析成环境变量；解析值不写入记录、不进错误文案、本包不接 logger。`Spec.Env` 明确是非机密配置面。⑥ **快照产出 kernel 契约**：`artifact.NewManifest`/`Manifest.Validate` 校验，冻结为递增的 `artifact.WorkspaceRevision`（初始摘要 = 环境指纹；快照后 = 清单总摘要），清单可交给 R-04 Artifact Store 逐条登记，修订可绑审批/重跑。⑦ **能力问询不另立判据**：出站复用 kernel `backend.EgressEnforcer`，内存复用 `backend.Capable`，失败哨兵直接用 `backend.ErrSilent`/`ErrNotSatisfied`。⑧ **不升 Stable、不改 ADR-0006 分工**：本包与会话驻留面同为 Experimental；`containerbackend` 仍是「宿主抄它、不 import 它」的参考实现，但本仓自己的装配层可以 import 它的 SessionBackend 类型（运行时内部依赖，不构成对外兼容承诺）。 |
| **后果** | ① 宿主得到一套可机械判定的工作区语义：五类作用域、复用/接管、TTL 回收、快照修订与多副本单写者；② 共享只读的写拒绝与隔离可写的冲突拒绝在**装配期**就失败，而不是等两边报告「各自成功」；③ 同名工作区换镜像/挂载/凭证不会被旧会话蒙混，必须显式 Destroy 或换 ID；④ 多副本并发 Prepare 同一工作区只有一个赢家，另一个收到 `ErrInUse`；并发创建重叠可写区只有一个落记录，另一个收到 `ErrWriteConflict`；⑤ 凭证值不落记录，审计面只有引用；但 `Spec.Env` 仍可能被宿主塞入机密——本包不替宿主做内容识别；⑥ 快照/修订与 R-04、K-03 审批绑定同一套 kernel 类型，不产生第二份清单格式；⑦ TTL 回收只覆盖「记录驱动」的对象；没有记录的后端孤儿仍由 `containerbackend` 的 TTL 兜底（SessionBackend 没有 List 面）；⑧ `CheckWrite` 是声明面判据，不解析 Exec 的 argv——真正的写强制仍归挂载只读与后端隔离。 |
| **依据** | runtime#82；runtime#66（会话驻留面）；kernel K-04（`artifact.WorkspaceRef/WorkspaceRevision/Manifest/Digest`）；kernel `worktree`（可写区冲突与 fail-closed）；kernel `backend.EgressEnforcer/Capable`（能力问询）；`sideeffect` 的「不猜着重试」纪律；用例：`workspace/spec_test.go`、`workspace/manager_test.go`（五作用域、共享只读写拒绝、隔离可写冲突、幂等/换环境拒收、Attach 代次、TTL/GC 失败可见、凭证不落库、并发单写者、快照修订）；`TestSnapshotManifestFeedsArtifactStore` 把快照清单条目逐条登记进 R-04 的 `localfs` 并核对摘要。 |

&gt; **一句话结论**：工作空间是会话驻留面之上的资源装配——五类作用域各有显式判据，Prepare 按环境指纹幂等复用、Attach 校验归属与代次，快照产出 kernel 修订/清单，多副本靠「存储版本 + 记录代次」CAS 与租约保证同一工作区只有一个写者。

---

## 为什么不能把 Session 直接当 Workspace

Session 的判据是「环境在不在、调用能不能跑」，Workspace 的判据是「这个环境属于谁、谁能写、这一版内容是什么」。把两者混在一起会出现三类事故：

- **归属消失**：两个执行体拿到同一个 Session，都以为自己是唯一写者；没有记录侧的租约，任何一方都无法证明对方越权。
- **复用失据**：宿主按自己的规则决定「复用哪个 Session」，镜像/挂载/凭证已经换了却仍接到旧环境上；报告里只有「复用成功」。
- **快照无身份**：内容被拍成文件清单，但没有单调修订与摘要绑定；审批通过的是哪一版内容无法判定。

本包把这三件事分别落到「记录 + 指纹 + 修订」上，Session 只负责执行。

## 为什么作用域要显式声明

五种形态的边界不同，不能用同一套默认值糊过去：

- task 是一次性脚本，复用一个带旧状态的容器通常不是本意；
- run/session 要跨步骤/回合延续，复用是常态；
- shared-readonly 是**多读者共享证据**，写必须被拒绝，且挂载必须只读（否则声明只读、挂载可写，写拒绝就是装饰）；
- isolated-writable 是**并行独立工作区**，可写区一旦重叠，两边的结论都不可信——这是 `worktree` 已经给出的判据，装配层只负责在创建时调用它。

缺省复用策略按作用域给（task/isolated-writable 默认 never，run/session/shared-readonly 默认 always），但宿主可以显式覆盖；`never` 不阻止**同一执行体**的幂等重入，只阻止不同执行体的自动接管。

## 为什么复用判据是环境指纹而不是「同名」

同名工作区的旧会话里可能装着旧依赖、旧环境变量、旧凭证。把它接到新声明上，等于让旧环境冒充新环境。指纹把「执行体能看见/摸到的东西」全部纳入：作用域、镜像引用（按原样字符串；要保证同摘要复用，宿主应使用 `name@sha256:…` 钉住）、挂载（顺序也纳入——挂载可能有层次语义）、非机密环境变量、凭证**引用**、内存上限、出站档位、可写/只读声明。生命周期配置（TTL/复用策略/销毁快照）不改变环境，故不纳入；改 TTL 不应该触发重建。

凭证解析值不纳入指纹：轮换凭据应让引用带版本，或先 Destroy；否则同一个引用指向的值变了，指纹看不出，复用会保留旧值。这是写明的局限。

## 为什么多副本要「版本 + 代次」双条件 CAS

只按记录代次 CAS 能防「同一 ID 两个写者」，但防不住「两个不同 ID 的隔离可写工作区同时创建、可写区重叠」：它们各自的记录代次条件都成立。把 `Store.View` 的单调版本也纳入 CAS 后，两个创建者必须基于同一份视图判定冲突，只有一个能把记录写进去；输家重新读视图后看到重叠，返回 `ErrWriteConflict`。

租约解决的是另一件事：同一工作区在**时间维度**上的单写者。Attach 必须给出归属与代次，租约未过期时其他执行体得到 `ErrInUse`；租约过期后按复用策略决定能否接管（run/session 默认允许，task/isolated-writable 默认拒绝）。共享只读不参与租约互斥——多读者没有第二份真相。

## 为什么销毁失败不能静默

驻留对象是泄漏面：它不会因为本地记录写了「已销毁」就消失。如果先落墓碑再销毁，销毁失败就永远没人重试；如果销毁失败却返回成功，宿主会以为资源已经回收。本包的方向是：**先销毁后端对象，成功后才落墓碑**；失败时记录保持活动并返回错误，GC 下一轮重试。`SnapshotOnDestroy` 同理：快照失败则不销毁。

## 为什么凭证只能以引用出现

凭证值一旦进入记录/日志/错误文案，就会跟着备份、审计导出、错误上报扩散。本包把凭证面收窄为「引用 + 宿主解析器」：记录里只有引用，解析值只在创建/Attach 的调用栈里存在，本包没有 logger 依赖，错误文案只报引用与键名。`Spec.Env` 保留为非机密配置面；宿主把机密塞进 Env 不在本包的识别能力内——这是有意的边界，不假装能做内容识别。

## 不做什么（拒收面）

- **不**新建容器编排/调度器：后端由宿主选好注入，scope 不参与选路；
- **不**把 `containerbackend` 升为 Stable，也不改变 ADR-0006 的「宿主抄它」分工；
- **不**解析 Exec 的 argv 判断写入：声明面 `CheckWrite` 是判据，强制归挂载只读/后端隔离；
- **不**检查绝对挂载路径之间的重叠：`worktree` 只判相对声明；绝对路径白名单是宿主/后端职责；
- **不**列后端孤儿对象：`SessionBackend` 没有 List 面，没有记录驱动的对象由后端 TTL 兜底；
- **不**定义业务工作区模板/凭证内容/网络白名单：白名单没有会话契约承载面，声明即拒绝，不静默丢弃。
