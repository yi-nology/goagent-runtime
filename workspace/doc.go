// Package workspace —— Workspace 生命周期装配（Runtime 装配层，runtime#82）。
//
// 生命周期: Experimental（v0.14.0 定级）——本包仍会改、删、拆；定级理由见
// api-lifecycle.yaml。
//
// # 定位：会话驻留面之上补「资源语义」
//
// `containerbackend` 的会话驻留面（runtime#66）解决「同一环境跨调用延续」：
// `Create → Exec → Destroy`。但「会话」不等于「工作空间」——环境属于谁、
// 作用域多大、何时复用、何时快照、何时回收，这些资源语义在会话面里没有
// 承载。本包在**不新建容器系统**的前提下把五类作用域装配到驻留面上。
//
// # 五类作用域（宿主词形，本包只判形态）
//
//   - task：单次脚本/任务；缺省不复用；
//   - run：整个运行（工作流/代理运行）跨步骤延续；
//   - session：多轮交互跨回合延续；
//   - shared-readonly：多个执行体读同一份证据——可写区必须为空，且所有
//     挂载必须只读（写拒绝是声明面的判据，见 Handle.CheckWrite）；
//   - isolated-writable：独立审查/方案生成——必须有可写区，且与其它活动
//     工作区的**可写区不得重叠**（kernel `worktree` 的冲突判据）。
//
// # 生命周期
//
//		Prepare → Attach → Exec → Snapshot → Destroy
//
//	  - Prepare 幂等：同一归属、同一执行体、同一环境声明重复调用命中同一
//	    驻留环境（不重建）；环境声明变化 ⇒ ErrSpecConflict，绝不静默换环境；
//	  - Attach 必须校验归属与代次（Owner + Generation），代次 0 一律拒绝；
//	  - Reuse 命中判据是**环境指纹**（作用域 + 镜像 + 挂载 + 凭证引用 +
//	    环境变量 + 资源/网络 + 可写声明）；生命周期配置（TTL/复用策略/
//	    销毁快照）不进指纹；
//	  - Snapshot 产出 kernel `artifact.Manifest` 与递增的
//	    `artifact.WorkspaceRevision`——清单可交给 R-04 的 Artifact Store 登记，
//	    修订可绑到审批/重跑判据（K-03/K-04）；
//	  - Destroy 幂等；销毁失败**不静默**，记录保持活动，GC 可重试。
//
// # 判据归 kernel，本包只做接线
//
//   - 修订身份/陈旧/冲突：`artifact.WorkspaceRevision` + `artifact.CheckRevision`；
//   - 清单：`artifact.NewManifest`/`Manifest.Validate`；
//   - 可写区冲突：`worktree.New` + `Plan.Conflicts`（自动检查自相矛盾声明）；
//   - 出站/预算能力：复用 kernel `backend.EgressEnforcer` / `backend.Capable`
//     与 `backend.ErrSilent` / `backend.ErrNotSatisfied`——不另立第二套
//     「兜得住」判据；
//   - 驻留执行：`containerbackend.SessionBackend`（可选面，Experimental）。
//
// # 凭证与日志
//
// 凭证只以 `CredentialRef` 出现，由宿主注入的 `CredentialResolver` 在创建
// 驻留环境时解析为环境变量；解析值不写入记录、不进错误文案、不落日志
// （本包没有 logger 依赖）。`Spec.Env` 是**非机密**配置面——机密请走凭证引用。
//
// # 多副本与归属
//
// Store 的 `View` 返回带单调版本号的记录视图，写入是「版本 + 记录代次」
// 双条件 CAS：两个副本同时 Prepare 同一工作区，只有一个能落记录；另一个
// 重新读视图后看到租约持有者不是自己 ⇒ ErrInUse。租约只约束**可写**作用域；
// 共享只读允许多个执行体并存。跨工作区的可写区冲突检查也基于同一版本视图，
// 因此并发创建的重叠可写区不会双赢。
//
// # 写明的局限（不做的）
//
//   - 不做容器编排/调度：后端由宿主选好注入，本包不按 scope 选后端；
//   - 不解析 Exec 的 argv 判断「这次调用会不会写」——写拒绝是声明面的
//     `CheckWrite`，真正的强制仍归挂载只读与后端隔离；
//   - 可写区冲突只看 `Spec.Writable` 的**相对路径声明**（worktree 词表），
//     不看 `backend.Mount` 的绝对宿主路径（那是宿主/后端的白名单职责）；
//   - 不列后端里的孤儿驻留对象（`SessionBackend` 没有 List 面）；没有记录
//     驱动的对象由 `containerbackend` 的 TTL 兜底，本包 GC 回收记录侧过期
//     工作区并调用 Destroy；
//   - 不定义业务工作区模板（镜像、目录布局、凭证内容都是宿主输入）；
//   - 不自动清理墓碑：Destroy 幂等与审计依赖记录，宿主按保留策略归档
//     （Store 实现负责）。
package workspace
