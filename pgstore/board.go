// board.go —— taskboard.Board 的 PostgreSQL 参考实现。
//
// # 判据落库形态
//
//   - **认领是读-判-写不可分割**：一个事务里 SELECT … FOR UPDATE 锁任务行，
//     依次判（不存在 / 终态 / 依赖 / 被活持有），通过才写——两个进程同时认领
//     同一任务时，输家会在行锁上等到赢家提交，然后读到 claimed 状态 ⇒
//     ErrTaken。并发正确性由 taskboard.ConcurrentClaim 的共享套件判。
//   - **令牌与接管代次由存储铸造**：令牌用随机 128 位（跨进程不复用不重合，
//     ABA 封死）；代次 = 该任务已见最大值 + 1，与令牌同一次写落库（同源）。
//   - **释放 / 完成 / 续期只认令牌**：条件更新 WHERE token = $2，影响行数为 0
//     即 ErrLeaseLost（迟到持有者放不掉别人的闸）。
//
// 到期时刻由**存储自己的时钟**算（可注入）：调用方的时钟与存储的时钟可能
// 对不上，跨进程时更不能假设一致。
package pgstore

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/scheduling"
	"github.com/yi-nology/goagent-kernel/taskboard"
)

// Submit 投递一条待认领任务（**宿主投递面**，不是 kernel 判据面）。
//
// kernel 的 taskboard.Board 契约只有「认领 / 释放 / 完成 / 续期」——投递
// 语义归宿主（不同宿主的投递规则不同：延迟、去重、优先级、扇入）。
// 本方法是 PG 参考实现给出的最小投递面：立即可领的 open 任务。
//
// 语义（每种形态都有明确落点，不静默吞）：
//
//   - 新 id            ⇒ 插入 open 任务；
//   - 同 id 且已终态   ⇒ 重新打开（新一轮提问：会话历史由 checkpoint
//     （done/failed）      累积，任务本身只是「待执行的一次」；重开时清
//     租约但**不重置 fence**——接管代次必须单调，
//     否则下游栅栏会被旧代次穿透）；
//   - 同 id 且进行中   ⇒ taskboard.ErrTaken（覆盖会让在途执行体的令牌
//     （claimed）        失效，且可能双执行——宁可拒绝也不覆盖）；
//   - 同 id 且已排队   ⇒ 幂等无操作（重复投递不报错；内容也不改：改动
//     （open）            会与已排队的那次提问不一致）。
func (b *BoardStore) Submit(ctx context.Context, t taskboard.Task) error {
	// 零值调度 = 旧行为逐字不变（runtime#173 的缺省零值纪律）。
	return b.SubmitScheduled(ctx, t, Schedule{})
}

// SubmitScheduled 带调度维度的投递面（runtime#173，additive）。
//
// priority 越大越先被 ClaimReady 挑中；NotBefore 之前批量领取不认（任务
// 仍在队列里，只是「还没到可执行时刻」）。零值 Schedule 与 Submit 完全同路。
// 单条 Claim 不读这两列——显式认领是宿主的意志，不做延迟拦截。
func (b *BoardStore) SubmitScheduled(ctx context.Context, t taskboard.Task, s Schedule) error {
	if t.ID == "" {
		return errors.New("pgstore: 投递任务缺 ID（空 ID = 无处安放）")
	}
	state := t.State
	if state == "" {
		state = taskboard.StateOpen
	}
	if state != taskboard.StateOpen {
		return errors.New("pgstore: 投递面只接受 open 状态的任务（其余状态是认领面在用）")
	}
	err := runTx(ctx, b.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO pgref_board_task (id, title, deps, state, seq, tenant, priority, not_before)
			 VALUES ($1, $2, $3, 'open', 1, $4, $5, $6)
			 ON CONFLICT (id) DO UPDATE SET
			     title = EXCLUDED.title,
			     deps = EXCLUDED.deps,
			     state = 'open',
			     tenant = EXCLUDED.tenant,
			     priority = EXCLUDED.priority,
			     not_before = EXCLUDED.not_before,
			     owner = NULL, token = NULL, until = NULL,
			     seq = pgref_board_task.seq + 1, updated_at = clock_timestamp()
			 WHERE pgref_board_task.state IN ('done', 'failed')`,
			string(t.ID), t.Title, depIDs(t.Deps), t.Tenant, s.Priority, nullableTime(s.NotBefore))
		if err != nil {
			return errors.Wrap(err, "pgstore: 投递任务失败", "task", string(t.ID))
		}
		if tag.RowsAffected() > 0 {
			return nil
		}
		// 冲突且未重开 ⇒ 看现有状态，给出明确结论（不静默成功）。
		var cur string
		if err := tx.QueryRow(ctx,
			`SELECT state FROM pgref_board_task WHERE id = $1`, string(t.ID)).Scan(&cur); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return errors.Wrap(err, "pgstore: 投递后任务行消失", "task", string(t.ID))
			}
			return errors.Wrap(err, "pgstore: 读任务状态失败", "task", string(t.ID))
		}
		switch taskboard.State(cur) {
		case taskboard.StateClaimed:
			return taskboard.ErrTaken
		case taskboard.StateOpen:
			return nil // 已在队列：幂等
		case taskboard.StateDone, taskboard.StateFailed:
			return taskboard.ErrTerminal
		default:
			return taskboard.ErrUnknownState
		}
	})
	if err != nil {
		return err
	}
	return nil
}

// BoardStore taskboard.Board（含 RenewingBoard）的 PostgreSQL 参考实现。
type BoardStore struct {
	pool *pgxpool.Pool
	// src 来源标识（controlplane.TaskSource，issue #268/#278）：控制面
	// Store 与任务权威面（本板）都用同一个 pool/schema 时返回相同值，
	// NewAuthoritativeStorePlane 据此在装配期判定「同一张任务表」。
	src string

	mu  sync.Mutex
	now func() time.Time
}

// NewBoardStore 构造任务认领面存储。
func NewBoardStore(pool *pgxpool.Pool) *BoardStore {
	// 默认（未注入）不读进程本地时钟：nowIn 走数据库 clock_timestamp——
	// 认领与续期的租约判定是跨节点共享的事实，时间源必须是数据库
	//（与 EffectStore 同口径，评审第三轮 P0）。
	return &BoardStore{pool: pool, src: poolSourceID(pool), now: nil}
}

// TaskSourceID 实现 controlplane.TaskSource：同一 schema 的 BoardStore 与
// ControlStore 报同一来源；不同 schema / 不同库报不同来源（装配期拒绝）。
func (b *BoardStore) TaskSourceID() string { return b.src }

// UseClock 注入时钟（boardtest 契约套件用）。
func (b *BoardStore) UseClock(now func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now != nil {
		b.now = now
	}
}

// nowIn 事务内的当前时刻：注入（boardtest 套件）→ 注入值；否则读数据库
// clock_timestamp。必须在**取得行锁之后**调用（与 EffectStore.nowIn 同款
// 理由：等锁时长不得计入租约寿命）。
func (b *BoardStore) nowIn(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	b.mu.Lock()
	injected := b.now
	b.mu.Unlock()
	if injected != nil {
		return injected(), nil
	}
	var t time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t); err != nil {
		return time.Time{}, errors.Wrap(err, "pgstore: 读数据库时间失败")
	}
	return t, nil
}

// Seed 摆初始任务（契约里没有「创建」入口：任务拓扑是宿主的资产）。
//
// 签名与套件要求的形态一致（boardtest 经 interface{ Seed(tasks ...Task) }
// 取用，没有 error 返回位）。落库失败时**panic**：这是装载入口，静默失败
// 会让套件在一张空表上跑出误导性的结论——摆不进去就当场响。
//
// 幂等：同 id 重摆覆盖内容并清租约（套件每个子测试从全新 schema 起步，
// 生产宿主通常只在装载拓扑时调用它）。
func (b *BoardStore) Seed(tasks ...taskboard.Task) {
	ctx := context.Background()
	err := runTx(ctx, b.pool, func(tx pgx.Tx) error {
		for _, t := range tasks {
			if t.ID == "" {
				continue
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO pgref_board_task (id, title, deps, state, seq, tenant)
				 VALUES ($1, $2, $3, $4, 1, $5)
				 ON CONFLICT (id) DO UPDATE SET
				     title = EXCLUDED.title, deps = EXCLUDED.deps, state = EXCLUDED.state,
				     tenant = EXCLUDED.tenant,
				     owner = NULL, token = NULL, until = NULL, seq = pgref_board_task.seq + 1, updated_at = clock_timestamp()`,
				string(t.ID), t.Title, depIDs(t.Deps), string(t.State), t.Tenant); err != nil {
				return errors.Wrap(err, "pgstore: 摆任务失败", "task", string(t.ID))
			}
		}
		return nil
	})
	if err != nil {
		panic(fmt.Sprintf("pgstore: Seed 摆任务失败（装载入口不容静默失败）: %v", err))
	}
}

// depIDs 把依赖 id 转成 TEXT[]（pgx 直接收 []string）。
func depIDs(deps []taskboard.TaskID) []string {
	out := make([]string, 0, len(deps))
	for _, d := range deps {
		out = append(out, string(d))
	}
	return out
}

// boardRow 任务行（列语义见 schema.go）。
type boardRow struct {
	id    string
	title string
	deps  []string
	state string
	owner *string
	token *string
	fence int64
	until *time.Time
	seq   int64
	// runID 控制面归属运行（issue #278）：任务状态的唯一位移载体，
	// pgref_run 不复制任务成员。
	runID string
	// tenant 宿主身份携带面（#63，开放键内核不解释语义）。
	tenant string
	// 调度维度（runtime#173）：pgstore 本地投递元数据，不进 kernel Task
	//（契约不变）——只有批量领取面消费。
	priority  int32
	notBefore *time.Time
}

// held 该任务当前是否仍被活持有（零值到期 = 不限期，当成已过期会让
// 「两个执行者同时认领」变成「两个赢家」）。
func (r *boardRow) held(now time.Time) bool {
	return r.state == string(taskboard.StateClaimed) &&
		(r.until == nil || r.until.After(now))
}

const boardCols = `id, title, deps, state, owner, token, fence, until, seq, run_id, tenant, priority, not_before`

func scanBoardRow(row pgx.Row) (*boardRow, error) {
	var r boardRow
	if err := row.Scan(&r.id, &r.title, &r.deps, &r.state, &r.owner, &r.token, &r.fence, &r.until, &r.seq, &r.runID, &r.tenant, &r.priority, &r.notBefore); err != nil {
		return nil, err
	}
	return &r, nil
}

// TaskLeaseAlive 实现 kernel scheduling.TaskLeaseOracle：任务是否仍被**活着**
// 持有（配额回收的前置判据）。
//
// 判据 = 任务存在、非终态、处于 claimed 且租约未过期；时间源与租约铸造同一
// 个时钟（注入时钟用于契约套件，生产读数据库 clock_timestamp）。未找到/
// 终态/非 claimed ⇒ false；claimed 且 Until 零值 = 不限期持有 ⇒ true。
func (b *BoardStore) TaskLeaseAlive(ctx context.Context, taskID string) (bool, error) {
	return withinTx(ctx, b.pool, func(tx pgx.Tx) (bool, error) {
		var (
			state string
			until *time.Time
		)
		err := tx.QueryRow(ctx,
			`SELECT state, until FROM pgref_board_task WHERE id = $1`, taskID).
			Scan(&state, &until)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, errors.Wrap(err, "pgstore: 读任务租约失败", "task", taskID)
		}
		if taskboard.State(state).Terminal() || taskboard.State(state) != taskboard.StateClaimed {
			return false, nil
		}
		if until == nil || until.IsZero() {
			return true, nil // 不限期持有
		}
		now, err := b.nowIn(ctx, tx)
		if err != nil {
			return false, err
		}
		return until.After(now), nil
	})
}

// 编译期锚点：任务板可作为配额回收的租约判定面。
var _ scheduling.TaskLeaseOracle = (*BoardStore)(nil)

// List 返回一致快照（单个事务内读完全部行）。
func (b *BoardStore) List(ctx context.Context) ([]taskboard.Task, error) {
	rows, err := b.pool.Query(ctx, `SELECT `+boardCols+` FROM pgref_board_task`)
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务快照失败")
	}
	defer rows.Close()
	var out []taskboard.Task
	for rows.Next() {
		r, err := scanBoardRow(rows)
		if err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析任务行失败")
		}
		out = append(out, r.task())
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务快照失败")
	}
	// 一致快照按 id 排序输出（判据会排序，这里先排好便于人读）。
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// task 行 → 契约值类型（拷贝语义：调用方改它不影响库）。
func (r *boardRow) task() taskboard.Task {
	t := taskboard.Task{
		ID:     taskboard.TaskID(r.id),
		Title:  r.title,
		State:  taskboard.State(r.state),
		Seq:    uint64(r.seq),
		Tenant: r.tenant,
	}
	for _, d := range r.deps {
		t.Deps = append(t.Deps, taskboard.TaskID(d))
	}
	if r.owner != nil {
		t.Owner = taskboard.AgentID(*r.owner)
	}
	if r.token != nil {
		t.Lease.Token = *r.token
		t.Lease.Fence = taskboard.Fence(r.fence)
	}
	if r.until != nil {
		t.Lease.Until = *r.until
	}
	return t
}

// Claim 认领一个任务（读-判-写不可分割：一个事务完成）。
func (b *BoardStore) Claim(ctx context.Context, id taskboard.TaskID, agent taskboard.AgentID, req taskboard.ClaimRequest) (taskboard.Task, error) {
	return withinTx(ctx, b.pool, func(tx pgx.Tx) (taskboard.Task, error) {
		r, err := lockTask(ctx, tx, id)
		if err != nil {
			return taskboard.Task{}, err
		}
		// 判定时刻：行锁之后取（见 nowIn 的调用位置要求）。
		now, err := b.nowIn(ctx, tx)
		if err != nil {
			return taskboard.Task{}, err
		}
		if r == nil {
			return taskboard.Task{}, errors.Wrap(taskboard.ErrNotFound, "任务不存在", "task", string(id))
		}
		// 状态可认领判定统一走 taskboard.State.Claimable（issue #360）：
		// 词表外 → ErrUnknownState，终态 → ErrTerminal；不得只判 done。
		if cerr := taskboard.State(r.state).Claimable(); cerr != nil {
			return taskboard.Task{}, errors.Wrap(cerr, "任务状态不可认领",
				"task", string(id), "state", r.state)
		}
		if err := depsDone(ctx, tx, r.deps); err != nil {
			return taskboard.Task{}, err
		}
		if r.held(now) {
			return taskboard.Task{}, errors.Wrap(taskboard.ErrTaken, "任务已被他人认领", "task", string(id))
		}

		// 铸一枚新令牌 + 接管代次，与状态写**同一次落库**（同源）：
		// 令牌跨进程不复用（随机），代次在同一任务上严格递增。
		token, err := mintToken()
		if err != nil {
			return taskboard.Task{}, err
		}
		fence := r.fence + 1
		var until *time.Time
		if req.TTL > 0 {
			u := now.Add(req.TTL)
			until = &u
		}
		r.state = string(taskboard.StateClaimed)
		r.owner = ptr(string(agent))
		r.token = ptr(token)
		r.fence = fence
		r.until = until
		r.seq++
		if _, err := tx.Exec(ctx,
			`UPDATE pgref_board_task SET state = $2, owner = $3, token = $4, fence = $5, until = $6, seq = $7, updated_at = clock_timestamp() WHERE id = $1`,
			string(id), r.state, r.owner, r.token, r.fence, r.until, r.seq); err != nil {
			return taskboard.Task{}, errors.Wrap(err, "pgstore: 认领写回失败", "task", string(id))
		}
		return r.task(), nil
	})
}

// lockTask 锁住并读取任务行；不存在返回 (nil, nil)。
func lockTask(ctx context.Context, tx pgx.Tx, id taskboard.TaskID) (*boardRow, error) {
	r, err := scanBoardRow(tx.QueryRow(ctx,
		`SELECT `+boardCols+` FROM pgref_board_task WHERE id = $1 FOR UPDATE`, string(id)))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, errors.Wrap(err, "pgstore: 读任务行失败", "task", string(id))
	}
	return r, nil
}

// depsDone 判依赖是否全部完成（不存在的依赖视为未完成）。
func depsDone(ctx context.Context, tx pgx.Tx, deps []string) error {
	for _, d := range deps {
		var state string
		err := tx.QueryRow(ctx, `SELECT state FROM pgref_board_task WHERE id = $1`, d).Scan(&state)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return errors.Wrap(taskboard.ErrBlocked, "依赖未完成", "dep", d)
			}
			return errors.Wrap(err, "pgstore: 读依赖失败", "dep", d)
		}
		if taskboard.State(state) != taskboard.StateDone {
			return errors.Wrap(taskboard.ErrBlocked, "依赖未完成", "dep", d)
		}
	}
	return nil
}

// mintToken 铸一枚随机令牌——形态契约单源 taskboard.MintLeaseToken
// （yi-nology/goagent-kernel#655，tok- 前缀 + 16 字节 hex 由词表主人铸造）。
func mintToken() (string, error) {
	return taskboard.MintLeaseToken()
}

func ptr[T any](v T) *T { return &v }

// Schedule 投递的调度维度（runtime#173，pgstore 本地投递元数据——kernel
// Task 契约不变，两列不进 Task）。
type Schedule struct {
	// Priority 越大越先被 ClaimReady 挑中。零值 = 与既有投递同序（全 0 时
	// 退化为按任务 id 序，行为逐字不变）。
	Priority int32
	// NotBefore 最早可执行时刻：之前批量领取不认。零值 = 立即可领。
	NotBefore time.Time
}

// 编译期契约断言：BoardStore 满足批量领取面（runtime#173，README「O(n) List
// 根治」排期的兑现）。
var _ taskboard.ReadyBoard = (*BoardStore)(nil)

// claimReadySQL 批量领取的单条 SQL（runtime#173）。
//
// 就绪判据逐条对齐 kernel ready.go 的契约（并把 coord 参考实现的候选筛选
// 翻译成 SQL，判定语义不另写一套）：
//
//   - 状态：open / failed（可重做）可领；claimed 仅在租约**已过期**时可领
//     （接管语义，until <= now）；done 是终态；**词表外状态不进候选**
//     （kernel State.Claimable 的 SQL 投影——白名单字面量是 PG 侧唯一
//     形态，pgstore/board_ready_test.go 用 kernel AllStates 出口逐态钉住
//     「SQL 白名单 ⇔ 内核词表」的对齐）；
//   - 依赖：全部 done 才可领（不存在的依赖 = 未完成，与 depsDone 同口径——
//     NOT EXISTS 翻译顺带覆盖 deps 数组重复元素的病态形态）；
//   - not_before：未到时刻的候选不领（NULL = 无约束）；
//   - ORDER BY priority DESC, id ASC：高优先级先出队；同优先级按 id 序
//     （与 coord 参考实现的候选排序同口径，全 0 优先级时行为与旧路一致）；
//   - FOR UPDATE OF t SKIP LOCKED：锁候选行、跳过被并发认领者锁住的行——
//     「同一任务至多一个赢家」由行锁保证，「不排队等锁」让并发副本各领各的。
const claimReadySQL = `
SELECT ` + boardCols + `
FROM pgref_board_task t
WHERE (
          t.state IN ('open', 'failed')
          OR (t.state = 'claimed' AND t.until IS NOT NULL AND t.until <= $2)
      )
  AND (t.not_before IS NULL OR t.not_before <= $2)
  AND NOT EXISTS (
          SELECT 1
          FROM unnest(t.deps) AS dep
          WHERE NOT EXISTS (
                  SELECT 1
                  FROM pgref_board_task d
                  WHERE d.id = dep
                    AND d.state = 'done'
              )
      )
ORDER BY t.priority DESC, t.id ASC
LIMIT $1
FOR UPDATE OF t SKIP LOCKED`

// ClaimReady 实现 taskboard.ReadyBoard（runtime#173）：一条 SQL 完成「筛就绪
// 候选 + 行锁 + 令牌/代次铸造 + 状态翻转」，判定与提交落在同一事务——
// 没有判定—提交窗口。就绪任务不足 n 时返回实际领到的（可为空），不报错。
func (b *BoardStore) ClaimReady(ctx context.Context, agent taskboard.AgentID, n int, req taskboard.ClaimRequest) ([]taskboard.Task, error) {
	if agent == "" {
		return nil, errors.New("pgstore: 批量领取缺执行者身份（空 agent 无法辨认知领者）")
	}
	if n <= 0 {
		return nil, errors.Wrap(taskboard.ErrInvalidBatch,
			"pgstore: 批量领取数量必须为正", "n", n)
	}
	return withinTx(ctx, b.pool, func(tx pgx.Tx) ([]taskboard.Task, error) {
		// 判定时刻：行锁之内取（与单条 Claim 的 nowIn 调用位置同一要求）。
		now, err := b.nowIn(ctx, tx)
		if err != nil {
			return nil, err
		}
		rows, err := tx.Query(ctx, claimReadySQL, n, now)
		if err != nil {
			return nil, errors.Wrap(err, "pgstore: 批量领取查询失败")
		}
		var locked []*boardRow
		for rows.Next() {
			r, err := scanBoardRow(rows)
			if err != nil {
				rows.Close()
				return nil, errors.Wrap(err, "pgstore: 解析任务行失败")
			}
			locked = append(locked, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, errors.Wrap(err, "pgstore: 批量领取读行失败")
		}
		rows.Close()

		out := make([]taskboard.Task, 0, len(locked))
		for _, r := range locked {
			token, err := mintToken()
			if err != nil {
				return nil, err
			}
			var until *time.Time
			if req.TTL > 0 {
				u := now.Add(req.TTL)
				until = &u
			}
			newState := string(taskboard.StateClaimed)
			newFence := r.fence + 1
			newSeq := r.seq + 1
			if _, err := tx.Exec(ctx,
				`UPDATE pgref_board_task SET state = $2, owner = $3, token = $4, fence = $5, until = $6, seq = $7, updated_at = clock_timestamp() WHERE id = $1`,
				r.id, newState, string(agent), token, newFence, until, newSeq); err != nil {
				return nil, errors.Wrap(err, "pgstore: 批量认领写回失败", "task", r.id)
			}
			claimed := *r
			claimed.state = newState
			claimed.owner = ptr(string(agent))
			claimed.token = ptr(token)
			claimed.fence = newFence
			claimed.until = until
			claimed.seq = newSeq
			out = append(out, claimed.task())
		}
		return out, nil
	})
}

// Release 归还认领（凭令牌）：非持有者释放一律被拒，不许静默成功。
func (b *BoardStore) Release(ctx context.Context, id taskboard.TaskID, token string) error {
	_, err := withinTx(ctx, b.pool, func(tx pgx.Tx) (bool, error) {
		if err := releaseOrComplete(ctx, tx, id, token, string(taskboard.StateOpen)); err != nil {
			return false, err
		}
		return false, nil
	})
	return err
}

// Complete 标记完成（凭令牌）：终态不带 owner，避免「谁做完的」与「谁还占着」混在一起。
//
// 凭据面 = 令牌 + 租约未过期（kernel v0.77 boardtest 新判据；判据走
// taskboard.LeaseHeld 单点）：过期持有者的完成被拒——终态内容取决于
// 「谁有资格提交」而不是「谁先提交」。校验与写回在同一事务（行锁）内，
// 与 Renew 同一纪律。
func (b *BoardStore) Complete(ctx context.Context, id taskboard.TaskID, token string) error {
	_, err := withinTx(ctx, b.pool, func(tx pgx.Tx) (bool, error) {
		r, err := lockTask(ctx, tx, id)
		if err != nil {
			return false, err
		}
		if r == nil {
			return false, errors.Wrap(taskboard.ErrNotFound, "任务不存在", "task", string(id))
		}
		now, err := b.nowIn(ctx, tx)
		if err != nil {
			return false, err
		}
		if r.state != string(taskboard.StateClaimed) || r.token == nil || *r.token != token {
			return false, errors.Wrap(taskboard.ErrLeaseLost, "租约令牌不匹配", "task", string(id))
		}
		if !r.held(now) {
			return false, errors.Wrap(taskboard.ErrLeaseLost, "租约已过期，资格终止（任务可被接管）", "task", string(id))
		}
		tag, err := tx.Exec(ctx,
			`UPDATE pgref_board_task
			    SET state = $2, owner = NULL, token = NULL, until = NULL, seq = seq + 1,
			        updated_at = clock_timestamp()
			  WHERE id = $1`,
			string(id), string(taskboard.StateDone))
		if err != nil {
			return false, errors.Wrap(err, "pgstore: 完成写回失败", "task", string(id))
		}
		if tag.RowsAffected() != 1 {
			return false, errors.Wrap(taskboard.ErrLeaseLost, "完成写回未命中", "task", string(id))
		}
		return false, nil
	})
	return err
}

// releaseOrComplete 释放与完成共用的条件更新：只认令牌，不认内容。
func releaseOrComplete(ctx context.Context, tx pgx.Tx, id taskboard.TaskID, token, state string) error {
	tag, err := tx.Exec(ctx,
		`UPDATE pgref_board_task
		    SET state = $3, owner = NULL, token = NULL, until = NULL, seq = seq + 1,
		        updated_at = clock_timestamp()
		  WHERE id = $1 AND token = $2 AND state = $4`,
		string(id), token, state, string(taskboard.StateClaimed))
	if err != nil {
		return errors.Wrap(err, "pgstore: 归还/完成写回失败", "task", string(id))
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	// 没命中：区分「任务不存在」与「令牌不匹配」——两者的处置不同。
	r, err := scanBoardRow(tx.QueryRow(ctx,
		`SELECT `+boardCols+` FROM pgref_board_task WHERE id = $1`, string(id)))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.Wrap(taskboard.ErrNotFound, "任务不存在", "task", string(id))
		}
		return errors.Wrap(err, "pgstore: 读任务行失败", "task", string(id))
	}
	return errors.Wrap(taskboard.ErrLeaseLost, "租约令牌不匹配", "task", string(id), "state", r.state)
}

// Renew 续期并确认持有资格（taskboard.RenewingBoard）。
//
// 校验（令牌是当前租约的 + 租约未过期）与延长在**同一个事务**里——原子；
// TTL 语义与 Claim 一致；续期不换令牌、不递增代次（续期不是接管）。
func (b *BoardStore) Renew(ctx context.Context, id taskboard.TaskID, token string, req taskboard.ClaimRequest) (taskboard.Task, error) {
	return withinTx(ctx, b.pool, func(tx pgx.Tx) (taskboard.Task, error) {
		r, err := lockTask(ctx, tx, id)
		if err != nil {
			return taskboard.Task{}, err
		}
		// 判定时刻：行锁之后取（见 nowIn 的调用位置要求）。
		now, err := b.nowIn(ctx, tx)
		if err != nil {
			return taskboard.Task{}, err
		}
		if r == nil {
			return taskboard.Task{}, errors.Wrap(taskboard.ErrNotFound, "任务不存在", "task", string(id))
		}
		if r.state != string(taskboard.StateClaimed) || r.token == nil || *r.token != token {
			return taskboard.Task{}, errors.Wrap(taskboard.ErrLeaseLost, "租约令牌不匹配", "task", string(id))
		}
		if !r.held(now) {
			return taskboard.Task{}, errors.Wrap(taskboard.ErrLeaseLost, "租约已过期，资格终止（请重新认领）", "task", string(id))
		}
		if req.TTL > 0 {
			u := now.Add(req.TTL)
			r.until = &u
		} else {
			r.until = nil
		}
		r.seq++
		if _, err := tx.Exec(ctx,
			`UPDATE pgref_board_task SET until = $2, seq = $3, updated_at = clock_timestamp() WHERE id = $1`,
			string(id), r.until, r.seq); err != nil {
			return taskboard.Task{}, errors.Wrap(err, "pgstore: 续期写回失败", "task", string(id))
		}
		return r.task(), nil
	})
}
