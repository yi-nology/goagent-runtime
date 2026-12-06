package agentloop

import (
	"context"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
)

// SignalType 运行侧在安全点消费的控制信号类型。
//
// 词表刻意比 kernel 九类干预指令窄：运行侧只需要「停/继续/注入消息」三类
// 可执行动作；Takeover/Retry/Reopen/RerunFrom 属流程/任务板面，由宿主在
// 控制面消费，不进入回合循环。
type SignalType string

const (
	// SignalPause 在安全点收敛暂停。
	SignalPause SignalType = "pause"
	// SignalCancel 取消运行（终态独占，不再接受新输入）。
	SignalCancel SignalType = "cancel"
	// SignalSteer 把一条用户消息立即注入下一轮。
	SignalSteer SignalType = "steer"
	// SignalQueue 把一条排队用户消息在安全点注入。
	SignalQueue SignalType = "queue"
)

// Valid 判信号类型是否在词表内。
func (t SignalType) Valid() bool {
	switch t {
	case SignalPause, SignalCancel, SignalSteer, SignalQueue:
		return true
	default:
		return false
	}
}

// Signal 安全点读到的一条控制信号。
type Signal struct {
	// ID 指令/队列条目的幂等 ID（Ack 与 checkpoint 去重都靠它）。
	ID string
	// Type 信号类型。
	Type SignalType
	// Content Steer/Queue 的用户消息正文；Pause/Cancel 为空。
	Content string
}

// Control 运行侧的控制面读取接缝（由宿主注入；nil = 不接控制面）。
//
// Poll 在安全点调用，返回待消费信号但不改变状态；Ack 在信号已进入
// checkpoint 后调用。Ack 丢失不会导致重复注入——checkpoint 快照里的
// control_consumed 集合是唯一性判据。
type Control interface {
	Poll(ctx context.Context, sessionID string) ([]Signal, error)
	Ack(ctx context.Context, sessionID string, ids []string) error
}

// ControlPausedField 快照 Fields 里的暂停安全点标记（"true" = 本快照是
// Pause 收敛点，恢复必须走 Resume 而不是再追加一条用户消息）。
const ControlPausedField = "control_paused"

// IsPausedSnapshot 判快照是否是暂停收敛的安全点。
//
// 集群/远程执行机据此在重新认领后选择 Resume（不重复追加任务标题）而不是
// Run；判据只认「running + 显式暂停标记」，不猜状态。
func IsPausedSnapshot(snap *checkpoint.Snapshot) bool {
	return snap != nil && snap.Status == contract.StatusRunning && snap.Fields[ControlPausedField] == "true"
}
