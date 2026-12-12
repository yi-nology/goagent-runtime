// history.go —— 会话快照历史加载、完整性校验、进度提交与运行标识生成。
package agentloop

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/stringx"
	"github.com/yi-nology/goagent-kernel/checkpoint"

	"github.com/yi-nology/goagent-runtime/chat"
)

// loadHistory 读恢复点：历史 + 已完成工具调用。首次运行（ErrNotFound）
// 返回初始历史（仅系统提示）。awaiting 状态的快照放行「最后一条 assistant
// 消息存在未答复调用」（挂起形态），更早消息的未答复仍是篡改。
func (l *Loop) loadHistory(ctx context.Context, sessionID string) (*checkpoint.Snapshot, []chat.Message, []string, []string, error) {
	snap, err := l.cfg.Store.Load(ctx, sessionID)
	if err != nil {
		if errors.Is(err, checkpoint.ErrNotFound) {
			msgs := []chat.Message{}
			if l.cfg.System != "" {
				msgs = append(msgs, chat.Message{Role: chat.RoleSystem, Content: l.cfg.System})
			}
			return nil, msgs, nil, nil, nil
		}
		return nil, nil, nil, nil, errors.Wrap(err, "读取会话快照失败", "session", sessionID)
	}
	allowPending := snap.Status == StatusAwaitingApproval
	// 账本放行面：**合法未完成调用**（崩溃窗口的产物）由账本背书——账本里
	// 那条调用还没收口 ⇒ 允许历史里留着未答复的调用；账本里没有 ⇒ 仍是篡改，
	// fail-closed 不变。
	legitimate, err := l.journalLegitimate(ctx, sessionID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if err := verifyHistory(snap.Fields[fieldHistory], allowPending, legitimate); err != nil {
		return nil, nil, nil, nil, errors.Wrap(err, "会话快照历史不完整", "session", sessionID)
	}
	var messages []chat.Message
	if raw := snap.Fields[fieldHistory]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &messages); err != nil {
			return nil, nil, nil, nil, errors.Wrap(err, "会话快照历史反序列化失败", "session", sessionID)
		}
	}
	var consumed []string
	if raw := snap.Fields[fieldControlConsumed]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &consumed); err != nil {
			return nil, nil, nil, nil, errors.Wrap(err, "控制面消费记录反序列化失败", "session", sessionID)
		}
	}
	return &snap, messages, append([]string(nil), snap.Done...), consumed, nil
}

// InputCommitted 判定「本轮用户输入是否已 commit 进会话历史」。
//
// 为什么需要这个判据（issue #233）：Run 与 Resume 的**唯一**差别是要不要
// 追加用户输入。崩溃接管 / 失败重试时，若分派判据只认「暂停收敛快照」，
// 那么任何**中途已提交**的快照都会走 Run ⇒ 同一句用户输入被重复追加进
// 历史（模型看到用户把同一句话说了两遍），且每次失败重试再叠一条。
//
// 口径：快照历史里已有一条内容等于 input 的**用户消息** ⇒ 本轮输入已经
// commit ⇒ 续跑必须走 Resume（不追加）。
//
// 读不到 / 解析不了 / 没有这条输入 ⇒ false（走 Run：把输入当作还没落进
// 历史）。本判据只读快照，不改它。
func InputCommitted(snap *checkpoint.Snapshot, input string) bool {
	if snap == nil || input == "" {
		return false
	}
	raw := snap.Fields[fieldHistory]
	if raw == "" {
		return false
	}
	var messages []chat.Message
	if err := json.Unmarshal([]byte(raw), &messages); err != nil {
		return false
	}
	for _, m := range messages {
		if m.Role == chat.RoleUser && m.Content == input {
			return true
		}
	}
	return false
}

// commit 落一次进度快照（序号严格递增），历史整体序列化进 Fields。
// 序号由调用侧单调游标管理（SeqGate 只判不分配），恢复时经 loadHistory
// 回灌——不回灌则本次 Seq=1 会被「已持久化序号 >= 本次」拒收。
//
// Joint 模式分派（issue #2 主体）：事件行随快照单事务落库（同生共死——
// 联合提交失败整批回滚）；提交成功后统一广播（进程内广播 fire-and-forget
// 无失败语义，数据已原子）。旧路径=先落快照，事件由 emit 即时发（向后兼容）。
//
// ★ **联合提交失败时本批事件作废，不保留待下轮重试**：重试的形态是
// 「重跑该回合」，新一轮会重新产生事件；把上一批挂在 pendings 里等下一轮
// 提交，等于把两轮的事件混进同一笔快照。失败即整批作废（数据面已回滚，
// 事件面随之为空——同生共死）。
func (l *Loop) commit(ctx context.Context, st *runState, status string) error {
	raw, err := json.Marshal(st.messages)
	if err != nil {
		return errors.Wrap(err, "会话历史序列化失败", "session", st.sessionID)
	}
	st.seq++
	fields := map[string]string{fieldHistory: string(raw)}
	if st.res.Paused {
		fields[ControlPausedField] = "true"
	}
	if len(st.controlConsumed) > 0 {
		ids := make([]string, 0, len(st.controlConsumed))
		for id := range st.controlConsumed {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		consumed, err := json.Marshal(ids)
		if err != nil {
			return errors.Wrap(err, "控制面消费记录序列化失败", "session", st.sessionID)
		}
		fields[fieldControlConsumed] = string(consumed)
	}
	snap := checkpoint.Snapshot{
		RunID:  st.sessionID,
		Seq:    st.seq,
		Status: status,
		Done:   append([]string(nil), st.done...),
		Fields: fields,
	}
	if l.cfg.Joint != nil {
		events := st.pendings
		st.pendings = nil
		if err := l.cfg.Joint.CommitWithEvents(ctx, snap, events); err != nil {
			return errors.Wrap(err, "联合提交失败", "session", st.sessionID)
		}
		if l.cfg.Bus != nil {
			for _, ev := range events {
				l.cfg.Bus.Broadcast(ev)
			}
		}
		return nil
	}
	if err := l.committer.Commit(ctx, snap); err != nil {
		return errors.Wrap(err, "进度快照落库失败", "session", st.sessionID)
	}
	return nil
}

// verifyHistory 历史完整性校验：assistant 的每个工具调用必须都有对应的
// tool 结果回填。不满足 = 存储里的历史不完整（崩溃窗口不会产出这种形态，
// 出现即外部篡改/实现漂移），fail-closed。
//
// allowPending（挂起形态放行面）：仅允许**最后一条** assistant 消息存在
// 未答复调用——这正是挂起提交的形态；更早消息的未答复调用仍是篡改。
func verifyHistory(raw string, allowPending bool, legitimate map[string]bool) error {
	if raw == "" {
		return nil
	}
	var messages []chat.Message
	if err := json.Unmarshal([]byte(raw), &messages); err != nil {
		return err
	}
	answered := map[string]bool{}
	for _, m := range messages {
		if m.Role == chat.RoleTool {
			answered[m.ToolCallID] = true
		}
	}
	lastAssistant := -1
	for i, m := range messages {
		if m.Role == chat.RoleAssistant {
			lastAssistant = i
		}
	}
	for i, m := range messages {
		if m.Role != chat.RoleAssistant {
			continue
		}
		for _, c := range m.ToolCalls {
			if answered[c.ID] {
				continue
			}
			// 放行面只有两种：挂起形态（最后一条 assistant 消息，等人工决策）
			// 与**合法未完成调用**（账本背书：账本里这条还没收口 ⇒ 崩溃窗口的
			// 产物，不是篡改）。两者都只认**最后一条** assistant 消息——更早
			// 消息的未答复仍是篡改。
			if i != lastAssistant {
				return errors.Newf("assistant 的工具调用缺少结果回填: call_id=%s tool=%s", c.ID, c.Name)
			}
			if allowPending || legitimate[c.ID] {
				continue
			}
			return errors.Newf("assistant 的工具调用缺少结果回填: call_id=%s tool=%s", c.ID, c.Name)
		}
	}
	return nil
}

// newID 铸造工具调用 ID。默认 crypto/rand；极端失败回退计数器+纳秒时间。
func (l *Loop) newID() string {
	if l.cfg.NewID != nil {
		return l.cfg.NewID()
	}
	return "call-" + l.randHex()
}

// newRunID 铸本次执行的身份（run- 前缀与工具调用 ID 区分；同一入口的
// NewID 覆盖面同时服务两者——测试脚本化时一处定序）。
func (l *Loop) newRunID() string {
	if l.cfg.NewID != nil {
		return "run-" + l.cfg.NewID()
	}
	return "run-" + l.randHex()
}

// randHex 12 字节随机 hex（委托 oekit/pkg/stringx.RandomTokenOrFallback，
// 失败显式回退进程内计数+时间戳）。
func (l *Loop) randHex() string {
	tok, _ := stringx.RandomTokenOrFallback(12, stringx.TokenHex, func() string {
		return time.Now().Format("20060102150405.000000000") + "-" +
			hex.EncodeToString([]byte{byte(l.fallback.Add(1))})
	})
	return tok
}

// forceFinalPrompt 强制收尾提示词：宿主注入优先，空值回落缺省文案。
func (l *Loop) forceFinalPrompt() string {
	if l.cfg.ForceFinalPrompt != "" {
		return l.cfg.ForceFinalPrompt
	}
	return defaultForceFinalPrompt()
}
