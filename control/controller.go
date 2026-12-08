package control

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/controlplane"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/internal/ident"
)

// casRetries 控制状态 CAS 竞争的有限重试次数。
const casRetries = 4

// casRetryCfg CAS 竞争统一重试口径（只对 ErrStale 重试、零退避、ctx 感知）。
var casRetryCfg = retry.Config{
	Attempts: casRetries,
	Retryable: func(err error) bool {
		return errors.Is(err, ErrStale)
	},
}

// Request 一条干预请求：kernel 指令 + 可选的用户消息正文。
//
// Steer / Queue 必须带 Content（注入模型的消息）；其余指令 Content 必须为空
// （不静默丢弃宿主误填的正文）。
type Request struct {
	// Command kernel 干预指令（ID/Type/Target/ExpectedGeneration/Operator/Basis）。
	Command controlplane.Command
	// Content Steer/Queue 的用户消息正文。
	Content string
}

// Validate 判请求是否自洽。
func (r Request) Validate() error {
	if err := r.Command.Validate(); err != nil {
		return errors.Wrap(ErrInvalidRequest, err.Error())
	}
	switch r.Command.Type {
	case controlplane.ActionSteer, controlplane.ActionQueue:
		if strings.TrimSpace(r.Content) == "" {
			return errors.Wrap(ErrInvalidRequest, fmt.Sprintf(
				"control: %s 指令必须带用户消息正文", r.Command.Type))
		}
	default:
		if r.Content != "" {
			return errors.Wrap(ErrInvalidRequest, fmt.Sprintf(
				"control: %s 指令不接受用户消息正文", r.Command.Type))
		}
	}
	return nil
}

// SubmitOptions 提交方已知的运行事实。
type SubmitOptions struct {
	// AtSafePoint 当前是否在安全点（已提交快照的步骤边界）。Pause 在非安全点
	// 会被 kernel 裁决为 deferred_at_safe_point（接受但等运行侧消费）。
	AtSafePoint bool
	// Terminal 运行是否已终局（来自 checkpoint 状态词表的终态判定）。
	Terminal bool
}

// Option 控制器装配项。
type Option func(*Controller) error

// WithClock 注入时钟（测试用）。
func WithClock(now func() time.Time) Option {
	return func(c *Controller) error {
		if now == nil {
			return errors.Wrap(ErrInvalidRequest, "control: 时钟不能为 nil")
		}
		c.now = now
		return nil
	}
}

// Controller 会话控制面控制器。
//
// 并发约定：进程内一把锁串行；跨副本由 Store 的版本 CAS 线性化。同一
// ExpectedGeneration 的并发指令恰有一个产生控制效果，输家得到
// rejected_stale（或 duplicate），不改变控制状态。
type Controller struct {
	store Store
	now   func() time.Time
	mu    sync.Mutex
}

// New 装配控制器。
func New(store Store, opts ...Option) (*Controller, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	c := &Controller{store: store, now: time.Now}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Declare 声明会话执行体支持的控制指令集合（缺省全不支持，fail-closed）。
//
// 每条会话在接收指令前必须显式声明；不同执行体（原生 Loop / 外部 Harness）
// 支持面不同，声明由宿主按执行体给出。
func (c *Controller) Declare(ctx context.Context, sessionID string, support controlplane.CommandSupport) error {
	if strings.TrimSpace(sessionID) == "" {
		return errors.Wrap(ErrInvalidRequest, "control: Declare 缺会话 ID")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	err := retry.Do(ctx, casRetryCfg, func(_ int) error {
		st, exists, err := c.load(ctx, sessionID)
		if err != nil {
			return err
		}
		if exists && st.Support == support {
			return nil
		}
		next := st
		next.SessionID = sessionID
		next.Support = support
		next.UpdatedAt = c.now()
		if next.Epoch == 0 {
			next.Epoch = 1
		}
		next.Version = st.Version + 1
		_, err = c.store.CAS(ctx, st.Version, next)
		return err
	})
	if errors.Is(err, ErrStale) {
		return errors.Wrap(ErrStale, "control: Declare 竞争重试耗尽")
	}
	return err
}

// Submit 投递一条干预指令并返回 kernel 裁决。
//
// 幂等：同一指令 ID 重复投递返回既有裁决；ID 相同但内容不同 ⇒ ErrIDConflict。
// 被接受的指令推进 Epoch（期望代次）；被拒/重复投递不推进——输家的预期
// 代次随赢家前进而陈旧，下一轮得到 rejected_stale。
//
// Pause/Resume/Cancel/Steer/Queue 由本包落到控制状态或队列；Takeover/
// Retry/Reopen/RerunFrom 只落裁决与留痕，真正的执行由宿主按 State.Commands
// 消费（workflow/taskboard 面）——本包不替流程引擎决定怎么重跑。
func (c *Controller) Submit(ctx context.Context, req Request, opts SubmitOptions) (controlplane.Decision, error) {
	if err := req.Validate(); err != nil {
		return controlplane.Decision{}, err
	}
	sessionID := req.Command.Target.RunID
	if strings.TrimSpace(sessionID) == "" {
		return controlplane.Decision{}, errors.Wrap(ErrInvalidRequest, "control: 指令缺目标 RunID")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	decision, err := retry.DoValue(ctx, casRetryCfg, func(_ int) (controlplane.Decision, error) {
		st, _, err := c.load(ctx, sessionID)
		if err != nil {
			return controlplane.Decision{}, err
		}
		if rec, ok := commandByID(st, req.Command.ID); ok {
			if !sameCommand(rec, req) {
				return controlplane.Decision{}, errors.Wrap(ErrIDConflict, fmt.Sprintf(
					"control: 指令 ID %q 已投递且内容不同", req.Command.ID))
			}
			return rec.Decision, nil
		}
		// 仅在期望代次仍是最新时判「已暂停」；并发输家的期望代次已经陈旧，
		// 应得到 kernel 的 rejected_stale，而不是宿主状态冲突。
		if req.Command.Type == controlplane.ActionPause &&
			req.Command.ExpectedGeneration == st.Epoch &&
			(st.Paused || st.PauseRequested != "") {
			return controlplane.Decision{}, errors.Wrap(ErrStateConflict,
				"control: 会话已暂停或暂停已受理（拒绝第二条 Pause）")
		}

		decision, err := controlplane.Decide(controlplane.TargetState{
			Generation:  st.Epoch,
			Terminal:    opts.Terminal,
			Cancelled:   st.Cancelled,
			AtSafePoint: opts.AtSafePoint,
			Duplicate:   false,
			Fenced:      false,
		}, st.Support, req.Command)
		if err != nil {
			return controlplane.Decision{}, errors.Wrap(err, "control: 指令裁决失败")
		}

		now := c.now()
		next := cloneState(st)
		next.SessionID = sessionID
		next.Version = st.Version + 1
		next.UpdatedAt = now
		if next.Epoch == 0 {
			next.Epoch = 1
		}
		next.Commands = append(next.Commands, CommandRecord{
			Command:   req.Command,
			Decision:  decision,
			Accepted:  decision.Accepted(),
			Content:   req.Content,
			CreatedAt: now,
		})
		if decision.Accepted() {
			next.Epoch++
			c.applyAccepted(&next, req, now)
		}
		if _, err := c.store.CAS(ctx, st.Version, next); err != nil {
			return controlplane.Decision{}, err
		}
		return decision, nil
	})
	if errors.Is(err, ErrStale) {
		return controlplane.Decision{}, errors.Wrap(ErrStale, "control: 指令投递竞争重试耗尽")
	}
	return decision, err
}

// applyAccepted 把已接受指令的控制效果写入状态（判据已由 Decide 给出）。
func (c *Controller) applyAccepted(st *State, req Request, now time.Time) {
	cmd := req.Command
	switch cmd.Type {
	case controlplane.ActionPause:
		st.PauseRequested = cmd.ID
	case controlplane.ActionResume:
		st.Paused = false
		st.PausedBy = ""
		st.PauseRequested = ""
	case controlplane.ActionCancel:
		st.Cancelled = true
		st.CancelRequested = cmd.ID
		st.CancelledBy = cmd.ID
		st.Paused = false
		st.PausedBy = ""
		st.PauseRequested = ""
	case controlplane.ActionSteer, controlplane.ActionQueue:
		kind := KindSteer
		if cmd.Type == controlplane.ActionQueue {
			kind = KindQueue
		}
		st.Queue = append(st.Queue, Item{
			ID:        cmd.ID,
			Kind:      kind,
			Content:   req.Content,
			Operator:  cmd.Operator,
			Basis:     cmd.Basis,
			CreatedAt: now,
		})
	}
}

// Poll 在安全点取待消费的控制信号（不改状态）。
//
// 优先顺序：Cancel > Pause > Steer/Queue。已取消/已暂停时队列不注入（等
// Resume 后再说）；Cancel/Pause 即使已消费仍会返回——新的 Run 必须能看见
// 「这个会话已经取消/暂停」，不能因为上一次收敛已 Ack 就重新开跑。
func (c *Controller) Poll(ctx context.Context, sessionID string) ([]agentloop.Signal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, exists, err := c.load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}
	if st.Cancelled {
		return []agentloop.Signal{{
			ID:   ident.FirstNonEmpty(st.CancelledBy, st.CancelRequested),
			Type: agentloop.SignalCancel,
		}}, nil
	}
	if st.Paused || st.PauseRequested != "" {
		return []agentloop.Signal{{
			ID:   ident.FirstNonEmpty(st.PausedBy, st.PauseRequested),
			Type: agentloop.SignalPause,
		}}, nil
	}
	signals := make([]agentloop.Signal, 0, len(st.Queue))
	for _, item := range st.Queue {
		signals = append(signals, agentloop.Signal{
			ID:      item.ID,
			Type:    signalType(item.Kind),
			Content: item.Content,
		})
	}
	return signals, nil
}

// Ack 标记运行侧已消费这些信号：Pause 落暂停、Cancel 留痕、队列条目移除。
//
// 幂等：未知/已消费的 ID 忽略。队列消费的「不重复注入」由 checkpoint 的
// control_consumed 集合兜底——Ack 丢失时下一次 Poll 会再给同一 ID，
// 运行侧按集合跳过并补 Ack。
func (c *Controller) Ack(ctx context.Context, sessionID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	err := retry.Do(ctx, casRetryCfg, func(_ int) error {
		st, exists, err := c.load(ctx, sessionID)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
		next := cloneState(st)
		changed := false
		for _, id := range ids {
			if id == "" {
				continue
			}
			if id == next.PauseRequested {
				next.Paused = true
				next.PausedBy = id
				next.PauseRequested = ""
				changed = true
			}
			if idx := queueIndex(next.Queue, id); idx >= 0 {
				next.Queue = append(next.Queue[:idx], next.Queue[idx+1:]...)
				changed = true
			}
			for i := range next.Commands {
				if next.Commands[i].Command.ID == id && !next.Commands[i].Consumed {
					next.Commands[i].Consumed = true
					changed = true
				}
			}
		}
		if !changed {
			return nil
		}
		next.Version = st.Version + 1
		next.UpdatedAt = c.now()
		_, err = c.store.CAS(ctx, st.Version, next)
		return err
	})
	if errors.Is(err, ErrStale) {
		return errors.Wrap(ErrStale, "control: Ack 竞争重试耗尽")
	}
	return err
}

// State 读会话控制状态（深拷贝）。
func (c *Controller) State(ctx context.Context, sessionID string) (State, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, exists, err := c.load(ctx, sessionID)
	if err != nil {
		return State{}, err
	}
	if !exists {
		return State{}, ErrNotFound
	}
	return st, nil
}

// Queue 读会话队列（深拷贝）。
func (c *Controller) Queue(ctx context.Context, sessionID string) ([]Item, error) {
	st, err := c.State(ctx, sessionID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return st.Queue, nil
}

// EditQueue 改一条排队消息的正文（不动指令幂等记录）。
func (c *Controller) EditQueue(ctx context.Context, sessionID, itemID, content, operator, basis string) error {
	if strings.TrimSpace(content) == "" {
		return errors.Wrap(ErrInvalidRequest, "control: 队列正文不能为空")
	}
	return c.mutateQueue(ctx, sessionID, itemID, "edit", operator, basis, func(items []Item, idx int) ([]Item, error) {
		items[idx].Content = content
		return items, nil
	})
}

// DeleteQueue 删除一条排队消息。
func (c *Controller) DeleteQueue(ctx context.Context, sessionID, itemID, operator, basis string) error {
	return c.mutateQueue(ctx, sessionID, itemID, "delete", operator, basis, func(items []Item, idx int) ([]Item, error) {
		return append(items[:idx], items[idx+1:]...), nil
	})
}

// MoveQueue 把一条排队消息移到 beforeID 之前；beforeID 为空 = 移到队尾。
func (c *Controller) MoveQueue(ctx context.Context, sessionID, itemID, beforeID, operator, basis string) error {
	return c.mutateQueue(ctx, sessionID, itemID, "move", operator, basis, func(items []Item, idx int) ([]Item, error) {
		item := items[idx]
		rest := append(items[:idx:idx], items[idx+1:]...)
		if beforeID == "" {
			return append(rest, item), nil
		}
		target := queueIndex(rest, beforeID)
		if target < 0 {
			return nil, errors.Wrap(ErrQueueItemNotFound, fmt.Sprintf(
				"control: 队列条目 %q 不存在（move 目标）", beforeID))
		}
		out := make([]Item, 0, len(rest)+1)
		out = append(out, rest[:target]...)
		out = append(out, item)
		out = append(out, rest[target:]...)
		return out, nil
	})
}

// mutateQueue 队列变更的公共 CAS 循环。
func (c *Controller) mutateQueue(ctx context.Context, sessionID, itemID, op, operator, basis string, fn func([]Item, int) ([]Item, error)) error {
	if strings.TrimSpace(operator) == "" || strings.TrimSpace(basis) == "" {
		return errors.Wrap(ErrInvalidRequest, "control: 队列变更缺操作者或依据")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	err := retry.Do(ctx, casRetryCfg, func(_ int) error {
		st, exists, err := c.load(ctx, sessionID)
		if err != nil {
			return err
		}
		if !exists {
			return errors.Wrap(ErrQueueItemNotFound, fmt.Sprintf(
				"control: 会话 %q 没有控制状态", sessionID))
		}
		idx := queueIndex(st.Queue, itemID)
		if idx < 0 {
			return errors.Wrap(ErrQueueItemNotFound, fmt.Sprintf(
				"control: 队列条目 %q 不存在", itemID))
		}
		items, err := fn(cloneState(st).Queue, idx)
		if err != nil {
			return err
		}
		next := cloneState(st)
		next.Queue = items
		next.QueueEdits = append(next.QueueEdits, QueueEdit{
			ItemID: itemID, Op: op, Operator: operator, Basis: basis, At: c.now(),
		})
		next.Version = st.Version + 1
		next.UpdatedAt = c.now()
		_, err = c.store.CAS(ctx, st.Version, next)
		return err
	})
	if errors.Is(err, ErrStale) {
		return errors.Wrap(ErrStale, "control: 队列变更竞争重试耗尽")
	}
	return err
}

// load 读状态；不存在时返回一个初始状态（Version 0，Epoch 1，未持久化）。
func (c *Controller) load(ctx context.Context, sessionID string) (State, bool, error) {
	st, err := c.store.Load(ctx, sessionID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return State{SessionID: sessionID, Epoch: 1}, false, nil
		}
		return State{}, false, errors.Wrap(err, "control: 读取控制状态失败")
	}
	return st, true, nil
}

// sameCommand 判同一指令 ID 的重复投递是否语义相同（ExpectedGeneration 可因
// 重试而变化，不算内容变化）。
func sameCommand(rec CommandRecord, req Request) bool {
	return rec.Command.Type == req.Command.Type &&
		rec.Command.Target == req.Command.Target &&
		rec.Command.Operator == req.Command.Operator &&
		rec.Command.Basis == req.Command.Basis &&
		rec.Command.Note == req.Command.Note &&
		rec.Content == req.Content
}

// signalType 队列来源 → agentloop 信号类型。
func signalType(k Kind) agentloop.SignalType {
	if k == KindQueue {
		return agentloop.SignalQueue
	}
	return agentloop.SignalSteer
}
