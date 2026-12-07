package workflow

import "context"

// GateWorkspace 人工闸**挂起期间的工作区策略**（R-03 联调，可选）。
//
// 工作区归 runtime `workspace` 包管（作用域/代次/快照/回收）；本接口只给
// 人工闸两个时机，让宿主把「挂起期释放还是保留、恢复时重建还是拿回」
// 做成可配置策略：
//
//   - Suspend：挂起快照**提交之后**调用。实现可按策略 Snapshot/Destroy
//     （释放执行资源）或保留租约；返回错误即挂起失败，但快照已是
//     waiting_approval（重试 Resume 不会丢工作区，因为 Suspend 失败时
//     工作区未被成功释放）。
//   - Reattach：**决策落地之前**调用（Resume / ReturnTo）。实现负责
//     Prepare/Attach 并校验代次；返回错误即决策不落，可原令牌重试。
//
// nil = 不启用（旧行为不变：工作区生命周期完全由宿主在闸外管理）。
type GateWorkspace interface {
	// Suspend 挂起快照提交后调用（gateID 是人工闸节点 ID）。
	Suspend(ctx context.Context, runID, gateID string) error
	// Reattach 决策落地前调用；失败即拒绝本次决策（可重试）。
	Reattach(ctx context.Context, runID, gateID string) error
}
