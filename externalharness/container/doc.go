// Package container —— External Harness 的容器执行后端装配（Runtime 装配层）。
//
// 生命周期: Experimental（v0.14.0 定级）——本包仍会改、删、拆；定级理由见
// api-lifecycle.yaml。
//
// # 定位
//
// `externalharness.Executor` 默认用本机 procx 跑 Adapter 的 argv；本包提供
// 一个 `externalharness.Runner` 实现，把同一条 argv 跑进
// `containerbackend.SessionBackend` 的驻留环境（Docker / K8s / OpenSandbox
// 由宿主注入）。判据不变：进程超时/取消/截断仍按进程事实覆盖 Adapter 的
// 解析结果；容器只是执行边界，不是第二套状态机。
//
// # 边界
//
//   - 镜像/Mounts/Budget 由宿主在 Spec 工厂里给（本包不选后端、不做调度）；
//   - 每次 Run 建会话、收场 Destroy（一次尝试一个环境；外部 Session 续跑
//     仍由 Harness Adapter 的 ResumePolicy 决定）；
//   - 环境变量按 Adapter 的白名单解析（名字从宿主环境取值，K=V 原样透传）；
//   - 驻留面是 containerbackend 参考实现的 Experimental 面；宿主抄它时仍按
//     ADR-0006 的分工，不把参考实现当稳定 API。
package container
