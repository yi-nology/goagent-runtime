// Package profile —— Agent Execution Profile 契约与装配接口（Runtime 装配层，runtime#85）。
//
// 生命周期: Experimental（v0.14.0 定级）——本包仍会改、删、拆；定级理由见
// api-lifecycle.yaml。
//
// # 定位：一份声明，四种部署形态共用
//
// Runtime / Cluster / Remote / SessionOptions 四套配置各写一遍模型、工具、
// 预算、审批、观测，字段名与默认值各一份；本包把**可声明的那部分**收成
// 一个版本化 Profile：执行体类型、工作区/权限、凭证引用、预算、输出契约、
// 能力要求。Go 函数值（Model/Tools/Observer/ApprovalGate）仍由宿主注入——
// 它们不是声明数据，不进 Profile。
//
// # 装配链
//
//	Profile（声明 + 校验）→ Binding（Profile + 执行体 Descriptor + 可用量
//	+ 凭证/ Schema 解析器）→ Settings（预算、凭证环境、输出校验器、工作区
//	声明）→ 四种配置面
//
// 能力匹配复用 kernel `runner.Match`（K-05）：缺能力/隔离不足/配额不足/
// 亲和冲突四类拒绝原因原样带回，不另写一套「尽力而为」。输出契约校验落到
// agentloop 的终答面：不合规结果按 failed 收场，不改写成 succeeded。
//
// # 边界
//
//   - 不管理 Profile（版本库/角色市场/UI 归宿主）；
//   - 不定义业务能力词表（`delegate.Capability` 是开放字符串）；
//   - 不注入 Model/Tools/Observer（Go 函数值归宿主装配）；
//   - 不实现 Schema 校验器（`SchemaResolver` 由宿主给，本包只判「不合规
//     不当成功」）；
//   - 凭证只以 `CredentialRef` 出现；解析值只在 `Settings.CredentialEnv`
//     里交给宿主，不写回 Profile、不进错误文案；
//   - 网络 allowlist 是声明：本包不假装能强制它，强制归执行后端/宿主。
package profile
