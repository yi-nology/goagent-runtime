// Package control —— 会话控制面装配（Runtime 装配层，runtime#81）。
//
// 生命周期: Experimental（v0.14.0 定级）——本包仍会改、删、拆；定级理由见
// api-lifecycle.yaml。
//
// # 定位：把 K-02 指令契约接到「可持久化、可恢复」的控制器
//
// kernel `controlplane` 只给判据：九类指令形状、执行体能力声明、`Decide`
// 的固定裁决次序。本包补的是宿主要的那层执行编排：
//
//   - 指令先落地、运行在安全点消费（与运行中的 Run 解耦）；
//   - 「存储版本 + 运行代次」双条件 CAS：并发指令恰有一个控制效果；
//   - 指令 ID 幂等：重复投递返回既有裁决，不重复施加；
//   - 会话级消息队列（追加/编辑/删除/排序），Steer/Queue 在安全点注入；
//   - 持久化 Store 契约 + 内存/单机文件参考实现：进程重启后未消费指令可恢复。
//
// # 判据归属
//
//   - 指令合法性、能力协商、终局/取消/重复/陈旧/安全点裁决：kernel
//     `controlplane.Decide`（本包不另写一份）；
//   - 运行状态/安全点：checkpoint 快照（已提交的步骤边界），本包只接收宿主
//     传入的 `SubmitOptions{AtSafePoint, Terminal}`，不解释状态词表；
//   - 队列消费的「恰一次」：由 checkpoint 快照里的 `control_consumed`
//     集合兜底（agentloop 提交时写入；控制面 Ack 只负责清队列与留痕，
//     不承担唯一性——重启后 Ack 丢失也不会重复注入）。
//
// # 边界
//
//   - 不做 RBAC/操作者鉴权：`Operator`/`Basis` 只作为留痕字段搬运；
//   - 不做长连接/推送：运行侧在安全点 `Poll`，控制面不反向调用执行体；
//   - 不定义运行状态机：`Paused`/`Cancelled` 是控制面事实，checkpoint 的
//     `Running`/`Cancelled` 仍由 agentloop 按 kernel contract 落库；
//   - 不实现跨进程锁：Store 的跨副本原子性由宿主实现（PG/SQLite 等），
//     参考 FileStore 只承诺单机进程内。
package control
