package cluster

import (
	"context"

	"github.com/yi-nology/goagent-kernel/invocation"
	"github.com/yi-nology/goagent-kernel/taskboard"
)

// JournalTakeoverGate 用工具调用账本判「旧执行体是否已收口」。
//
// 判据：会话账本（journal）里的每条调用都必须是终态（rejected /
// result_recorded）。存在 planned/approved/executing/applied/uncertain/failed
// 等未收口状态 ⇒ 不接管——旧执行体可能仍在施加副作用，或结果未知。
//
// 这是 host 可直接装进 Cluster/RemoteConfig.ReconcileTakeover 的参考实现：
//
//	ReconcileTakeover: cluster.JournalTakeoverGate(store.Journal())
//
// 账本读失败按 error 上抛（调用方 fail-closed 不接管）。更细的裁决
// （sideeffect 未知态、handoff 回执、外部会话状态）仍由宿主组合；本函数
// 只回答「账本上还有没有欠收口的调用」。
func JournalTakeoverGate(store invocation.Store) func(ctx context.Context, t taskboard.Task) (bool, error) {
	if store == nil {
		return nil
	}
	return func(ctx context.Context, t taskboard.Task) (bool, error) {
		entries, err := store.List(ctx, string(t.ID))
		if err != nil {
			return false, err
		}
		for _, e := range entries {
			if !invocation.Terminal(e.State) {
				return false, nil
			}
		}
		return true, nil
	}
}
