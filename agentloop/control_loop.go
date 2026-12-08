// control_loop.go —— 回合循环在安全点与入口前对会话控制面（Pause/Cancel/Steer/Queue）的消费逻辑。
package agentloop

import (
	"context"

	"github.com/oekit/pkg/errors"
	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/chat"
)

// controlCancelled 在挂起等审批的会话上只看取消信号（暂停不打断等待审批）。
func (l *Loop) controlCancelled(ctx context.Context, st *runState) (bool, error) {
	if l.cfg.Control == nil {
		return false, nil
	}
	signals, err := l.cfg.Control.Poll(ctx, st.sessionID)
	if err != nil {
		return false, errors.Wrap(err, "控制面读取失败", "session", st.sessionID)
	}
	for _, sig := range signals {
		if sig.Type != SignalCancel {
			continue
		}
		st.res.Status = contract.StatusCancelled
		st.res.ControlCommandID = sig.ID
		l.ackControl(ctx, st, []string{sig.ID})
		return true, nil
	}
	return false, nil
}

// controlPreflight 在 Run/Resume 开始前看一次控制面：已取消/已暂停的会话
// 不应先追加用户消息或补施加账本里的工具副作用。
func (l *Loop) controlPreflight(ctx context.Context, st *runState, allowPause bool) (stop bool, err error) {
	if l.cfg.Control == nil {
		return false, nil
	}
	signals, err := l.cfg.Control.Poll(ctx, st.sessionID)
	if err != nil {
		return true, errors.Wrap(err, "控制面读取失败", "session", st.sessionID)
	}
	for _, sig := range signals {
		switch sig.Type {
		case SignalCancel:
			st.res.Status = contract.StatusCancelled
			st.res.ControlCommandID = sig.ID
			l.ackControl(ctx, st, []string{sig.ID})
			return true, nil
		case SignalPause:
			if !allowPause {
				continue
			}
			st.res.Paused = true
			st.res.ControlCommandID = sig.ID
			if err := l.cfg.Control.Ack(ctx, st.sessionID, []string{sig.ID}); err != nil {
				return true, errors.Wrap(err, "控制面暂停确认失败", "session", st.sessionID)
			}
			return true, nil
		}
	}
	return false, nil
}

// controlAtSafePoint 在回合边界消费控制信号。
//
// 调用点必须是**已提交快照的步骤边界**（外层循环顶部）：此刻历史里没有
// 悬而未决的工具调用，提交 running/cancelled 快照都能通过历史完整性检查。
func (l *Loop) controlAtSafePoint(ctx context.Context, st *runState) (stop bool, err error) {
	if l.cfg.Control == nil {
		return false, nil
	}
	signals, err := l.cfg.Control.Poll(ctx, st.sessionID)
	if err != nil {
		return true, errors.Wrap(err, "控制面读取失败", "session", st.sessionID)
	}
	if len(signals) == 0 {
		return false, nil
	}
	// Cancel 优先：取消封口后不再注入队列/暂停。
	for _, sig := range signals {
		if sig.Type != SignalCancel {
			continue
		}
		st.res.Status = contract.StatusCancelled
		st.res.ControlCommandID = sig.ID
		l.emit(ctx, st, EventSessionState, map[string]any{
			"status": contract.StatusCancelled, "control_command_id": sig.ID,
		})
		if err := l.commit(ctx, st, contract.StatusCancelled); err != nil {
			return true, err
		}
		l.ackControl(ctx, st, []string{sig.ID})
		return true, nil
	}
	// Pause 次之：安全点提交 running 快照后返回，队列等 Resume 后再注入。
	for _, sig := range signals {
		if sig.Type != SignalPause {
			continue
		}
		st.res.Paused = true
		st.res.ControlCommandID = sig.ID
		l.emit(ctx, st, EventSessionState, map[string]any{
			"status": contract.StatusRunning, "paused": true, "control_command_id": sig.ID,
		})
		if err := l.commit(ctx, st, contract.StatusRunning); err != nil {
			return true, err
		}
		l.ackControl(ctx, st, []string{sig.ID})
		return true, nil
	}
	// Steer/Queue：注入用户消息；先提交带 control_consumed 的快照，再 Ack。
	var ids []string
	injected := false
	for _, sig := range signals {
		if sig.Type != SignalSteer && sig.Type != SignalQueue {
			continue
		}
		ids = append(ids, sig.ID)
		if st.controlConsumed[sig.ID] {
			continue // 崩溃后重投：已进历史，不再注入
		}
		st.messages = append(st.messages, chat.Message{Role: chat.RoleUser, Content: sig.Content})
		st.controlConsumed[sig.ID] = true
		injected = true
	}
	if len(ids) == 0 {
		return false, nil
	}
	if injected {
		if err := l.commit(ctx, st, contract.StatusRunning); err != nil {
			return true, err
		}
	}
	l.ackControl(ctx, st, ids)
	return false, nil
}

// ackControl 尽力收口控制信号；失败只计数（快照里的 control_consumed 已
// 保证不重复注入，下一次 Poll 会重发同一 ID 并补 Ack）。
func (l *Loop) ackControl(ctx context.Context, st *runState, ids []string) {
	if l.cfg.Control == nil || len(ids) == 0 {
		return
	}
	if err := l.cfg.Control.Ack(ctx, st.sessionID, ids); err != nil {
		st.res.ControlAckFailed++
	}
}
