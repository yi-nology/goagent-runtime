package control

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/controlplane"
)

// Kind 队列条目来源：Steer（立即转向）与 Queue（排队下一轮）在消费节拍上
// 都注入为一条用户消息，但保留来源让审计/读面可区分。
type Kind string

const (
	// KindSteer Steer 指令入队。
	KindSteer Kind = "steer"
	// KindQueue Queue 指令入队。
	KindQueue Kind = "queue"
)

// Valid 判来源是否在词表内。
func (k Kind) Valid() bool { return k == KindSteer || k == KindQueue }

// Item 会话队列的一条消息。
type Item struct {
	// ID 指令 ID（同时是队列条目的幂等键）。
	ID string `json:"id"`
	// Kind 来源（steer/queue）。
	Kind Kind `json:"kind"`
	// Content 注入的用户消息正文。
	Content string `json:"content"`
	// Operator / Basis 留痕字段（原样搬运，不做鉴权）。
	Operator string `json:"operator"`
	Basis    string `json:"basis"`
	// CreatedAt 入队时间。
	CreatedAt time.Time `json:"created_at"`
}

// QueueEdit 队列编辑留痕（编辑/删除/排序不是干预指令，但同样要回答
// 「谁依据什么改了队列」）。
type QueueEdit struct {
	// ItemID 被编辑的条目。
	ItemID string `json:"item_id"`
	// Op 操作（edit/delete/move）。
	Op string `json:"op"`
	// Operator / Basis 留痕字段。
	Operator string `json:"operator"`
	Basis    string `json:"basis"`
	// At 操作时间。
	At time.Time `json:"at"`
}

// CommandRecord 一条已投递指令及其裁决（含被拒指令——拒绝也要留痕）。
type CommandRecord struct {
	// Command 原始指令。
	Command controlplane.Command `json:"command"`
	// Decision kernel 裁决结论。
	Decision controlplane.Decision `json:"decision"`
	// Accepted 是否被接受（含 deferred_at_safe_point）。
	Accepted bool `json:"accepted"`
	// Content Steer/Queue 的用户消息正文（其它指令为空；重复 ID 的语义比对用）。
	Content string `json:"content,omitempty"`
	// Consumed 运行侧是否已消费（Pause/Cancel 的 Ack；队列条目移除后置位）。
	Consumed bool `json:"consumed,omitempty"`
	// CreatedAt 投递时间。
	CreatedAt time.Time `json:"created_at"`
}

// State 一个会话的控制状态（跨副本唯一真相）。
//
// Epoch 是指令的期望代次来源：每接受一条指令 +1；被拒/重复投递**不前进**。
// Version 是存储 CAS 版本：每次写（含拒绝留痕/队列编辑）+1。
type State struct {
	// SessionID 会话身份。
	SessionID string `json:"session_id"`
	// Version 存储版本（CAS 用）。
	Version uint64 `json:"version"`
	// Epoch 运行视图代次（指令 ExpectedGeneration 的来源；初始为 1）。
	Epoch uint64 `json:"epoch"`
	// Support 执行体能力声明（零值 = 全不支持，fail-closed）。
	Support controlplane.CommandSupport `json:"support"`
	// Commands 已投递指令（按投递顺序；重复 ID 只留第一条）。
	Commands []CommandRecord `json:"commands,omitempty"`
	// Queue 待注入的用户消息（按顺序消费）。
	Queue []Item `json:"queue,omitempty"`
	// QueueEdits 队列编辑留痕。
	QueueEdits []QueueEdit `json:"queue_edits,omitempty"`
	// PauseRequested 已接受但尚未在安全点收敛的 Pause 指令 ID。
	PauseRequested string `json:"pause_requested,omitempty"`
	// Paused 已在安全点收敛的暂停。
	Paused bool `json:"paused,omitempty"`
	// PausedBy 造成暂停的指令 ID（Paused=true 时有效）。
	PausedBy string `json:"paused_by,omitempty"`
	// CancelRequested 已接受的 Cancel 指令 ID。
	CancelRequested string `json:"cancel_requested,omitempty"`
	// Cancelled 取消已封口（终局；后续指令一律 rejected_cancelled）。
	Cancelled bool `json:"cancelled,omitempty"`
	// CancelledBy 造成取消的指令 ID。
	CancelledBy string `json:"cancelled_by,omitempty"`
	// UpdatedAt 最近一次写入时间。
	UpdatedAt time.Time `json:"updated_at"`
}

// Store 控制面状态的持久化契约。
//
// 判据：
//   - Load 在状态不存在时返回 ErrNotFound；
//   - CAS 只有在 expectedVersion 等于当前版本时成功（0 = 必须不存在），
//     成功写入后 State.Version 必须为 expectedVersion+1；
//   - 返回的状态必须是深拷贝（调用方改不动存储内部状态）。
//
// 跨副本的原子性由实现方保证（PG 行锁/条件更新、SQLite 事务）；参考
// MemStore 只覆盖单进程，FileStore 只覆盖单机。
type Store interface {
	// Load 读一个会话的控制状态。
	Load(ctx context.Context, sessionID string) (State, error)
	// CAS 条件写入，返回写入后的版本。
	CAS(ctx context.Context, expectedVersion uint64, next State) (uint64, error)
}

// MemStore 进程内参考实现（测试/单进程）。
type MemStore struct {
	mu     sync.Mutex
	states map[string]State
}

// NewMemStore 建一个空的进程内控制存储。
func NewMemStore() *MemStore {
	return &MemStore{states: make(map[string]State)}
}

// Load 实现 Store。
func (s *MemStore) Load(ctx context.Context, sessionID string) (State, error) {
	if err := ctx.Err(); err != nil {
		return State{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[sessionID]
	if !ok {
		return State{}, ErrNotFound
	}
	return cloneState(st), nil
}

// CAS 实现 Store。
func (s *MemStore) CAS(ctx context.Context, expectedVersion uint64, next State) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := validateNextState(expectedVersion, next); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.states[next.SessionID]
	switch {
	case expectedVersion == 0:
		if exists {
			return 0, errors.Wrap(ErrStale, fmt.Sprintf(
				"control: 会话 %q 的控制状态已存在（创建条件不成立）", next.SessionID))
		}
	case !exists:
		return 0, errors.Wrap(ErrStale, fmt.Sprintf(
			"control: 会话 %q 的控制状态不存在（更新条件不成立）", next.SessionID))
	case current.Version != expectedVersion:
		return 0, errors.Wrap(ErrStale, fmt.Sprintf(
			"control: 会话 %q 的控制状态版本已变化（期望 %d，当前 %d）",
			next.SessionID, expectedVersion, current.Version))
	}
	s.states[next.SessionID] = cloneState(next)
	return next.Version, nil
}

// validateNextState 判一次写入是否自洽（所有 Store 实现共用）。
func validateNextState(expectedVersion uint64, next State) error {
	if next.SessionID == "" {
		return errors.Wrap(ErrInvalidRequest, "control: 控制状态缺会话 ID")
	}
	if next.Version != expectedVersion+1 {
		return errors.Wrap(ErrInvalidRequest, fmt.Sprintf(
			"control: 新版本必须是旧版本 +1（旧 %d，新 %d）", expectedVersion, next.Version))
	}
	if next.Epoch == 0 {
		return errors.Wrap(ErrInvalidRequest, "control: 控制状态缺代次（0 不是一次真实视图）")
	}
	return nil
}

// cloneState 深拷贝控制状态（Commands/Queue/QueueEdits 的切片与元素）。
func cloneState(st State) State {
	st.Commands = slices.Clone(st.Commands)
	st.Queue = slices.Clone(st.Queue)
	st.QueueEdits = slices.Clone(st.QueueEdits)
	return st
}

// commandByID 在已投递指令里按 ID 查找。
func commandByID(st State, id string) (CommandRecord, bool) {
	for _, rec := range st.Commands {
		if rec.Command.ID == id {
			return rec, true
		}
	}
	return CommandRecord{}, false
}

// queueIndex 在队列里按 ID 查找。
func queueIndex(items []Item, id string) int {
	for i, item := range items {
		if item.ID == id {
			return i
		}
	}
	return -1
}
