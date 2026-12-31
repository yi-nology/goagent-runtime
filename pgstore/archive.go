// archive.go —— 执行历史的**增量归档出口**（issue #181）。
//
// # 三类面与各自的保留判据
//
//   - 事件面（pgref_event）：会话终态后 N 天可归档；
//   - 快照面（pgref_snapshot）：终态后随会话归档；
//   - 任务面（pgref_board_task）：终态后 N 天可清理。
//
// 判据的**可执行版本**（具体字段 + 判定条件）见 docs/RETENTION.md；本文件
// 是它的落库实现。
//
// # 形态：按游标批量导出 + 清理（与 eventbus 的游标纪律同款）
//
//   - 游标持久化在 pgref_archive_cursor：数值游标（事件面 = 事件 id）与键游标
//     （快照面 / 任务面 = 主键）各司其职，**单调不减**（只前进，用 GREATEST
//     吸收回退写）；
//   - 导出：按游标读一批 → 写归档桶（幂等：同 Key 覆盖写）→ 落墓碑 → 推进
//     游标（同一事务）；
//   - 清理进度游标也落在同一行（cleanup_pos / cleanup_key）：记录本轮清理扫到
//     哪一行，**按批前进、到窗口末尾绕回队头**（不单调，不走 GREATEST）。一轮
//     只扫 BatchSize 行 ⇒ 队头一批暂时清不了的行（活跃运行 / 未到保留期）只
//     会让轮次多转几圈，不会把其后已超期的行永久挡住（runtime#260）；
//   - 清理：只删「已导出 ∧ 终态 ∧ 已过保留期 ∧ 不属于活跃运行」的行；内容
//     留墓碑（pgref_archive_tombstone）⇒ **对账可回查**，不是物理消失；
//   - 幂等可重跑：导出重跑写同样的 Key（归档桶覆盖写、墓碑主键去重）、清理
//     重跑不再命中已删的行 ⇒ 重跑不重复。
//
// # 为什么不静默删事件
//
// 事件面是「无空洞推进」的流（eventbus.Outbox 契约）：删掉还没被消费的帧，
// 订阅侧会**静默丢帧**。⇒ 清理事件行必须落在**安全压缩点**之下——
// CompactGuard 给出该点（缺省实现取所有尾随消费者的最小游标；没有登记任何
// 消费者 ⇒ 无安全点 ⇒ 不清理，fail-closed）。
//
// # 默认不开启
//
// 本包只提供出口；宿主**显式装配**才生效（NewArchiver + 周期调用 Run）。
// 未装配 ⇒ 没有任何表被写、没有一行被删（全仓行为逐字不变）。
package pgstore

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/taskboard"
)

// ArchiveSurface 归档面。
type ArchiveSurface string

const (
	// ArchiveSurfaceEvent 事件面（pgref_event）。
	ArchiveSurfaceEvent ArchiveSurface = "event"
	// ArchiveSurfaceSnapshot 快照面（pgref_snapshot）。
	ArchiveSurfaceSnapshot ArchiveSurface = "snapshot"
	// ArchiveSurfaceTask 任务面（pgref_board_task）。
	ArchiveSurfaceTask ArchiveSurface = "task"
)

// ArchiveRecord 一条归档记录（导出到归档桶的最小单元）。
type ArchiveRecord struct {
	// Surface 归档面。
	Surface ArchiveSurface
	// Key 幂等键（同 Key 重复写必须是同一结果——覆盖写）。
	Key string
	// Tenant 租户（默认布局为空串）。
	Tenant string
	// Payload 记录内容（JSON / 编码后的行）。
	Payload []byte
	// OccurredAt 记录的发生时刻（保留期与对账用）。
	OccurredAt time.Time
}

// ArchiveSink 归档桶写面（宿主提供：对象存储 / 文件 / 另一张表）。
//
// 幂等要求：同一 Key 重复写必须得到同一结果（覆盖写）。否则「导出成功但
// 落库失败 ⇒ 重跑」会写出重复副本。
type ArchiveSink interface {
	Write(ctx context.Context, rec ArchiveRecord) error
}

// ArchivePolicy 保留判据参数（宿主装配期给定）。
//
// 零值 = 保留期 0（到点即可归档）——宿主应显式给天数；保留期从**终态时刻**
// 起算（不是从最后一条记录的时刻）。
type ArchivePolicy struct {
	// EventRetention 事件面保留期（会话终态后 N 天）。
	EventRetention time.Duration
	// SnapshotRetention 快照面保留期（终态后随会话归档的兜底期限）。
	SnapshotRetention time.Duration
	// TaskRetention 任务行保留期（终态后 N 天）。
	TaskRetention time.Duration
	// BatchSize 单批条数（缺省 100）。
	BatchSize int
}

// Terminal 终态结论。
type Terminal struct {
	// Terminal 是否已终态。
	Terminal bool
	// EndedAt 终态时刻（保留期起算点）。
	//
	// 零值 = 未知 ⇒ 调用方按「保留期无从起算」处理（fail-closed：不清理）。
	EndedAt time.Time
}

// TerminalJudge 终态判定面（宿主注入）。
//
// 为什么注入而不是本包自己判：「哪些状态算终态、终态时刻是哪一刻」是宿主的
// 词表（kernel contract 给了状态词表，但装配期的取舍归宿主）⇒ 本包只消费
// 结论，不发明第二套判据。
type TerminalJudge interface {
	// SessionTerminal 会话是否已终态（终态时刻用于保留期起算）。
	SessionTerminal(ctx context.Context, sessionID string) (Terminal, error)
	// RunTerminal 运行是否已终态（终态时刻用于保留期起算）。
	RunTerminal(ctx context.Context, runID string) (Terminal, error)
}

// CompactGuard 安全压缩点（事件面专用）。
//
// 低于该点的帧不得清理——那是「还没被消费完」的窗口（eventbus 的无空洞推进
// 契约）。缺省实现取所有尾随消费者的最小游标。
type CompactGuard interface {
	// SafePoint 安全压缩点（事件 id）；0 = 无安全点（不清理）。
	SafePoint(ctx context.Context) (uint64, error)
}

// SessionReleaser 会话归档后的**读面降级**钩子（宿主注入）。
//
// 例：trace.Collector.Reset —— 长驻进程的内存投影在会话归档后必须回收，
// 否则读面会一直端着一份「看起来还在跑」的旧视图。
type SessionReleaser interface {
	// ReleaseSession 会话已归档，释放它的读面。
	ReleaseSession(ctx context.Context, sessionID string) error
}

// ArchiveStats 一轮归档的结果。
type ArchiveStats struct {
	// Exported 各面导出的条数。
	Exported map[ArchiveSurface]int
	// Cleaned 各面清理的条数。
	Cleaned map[ArchiveSurface]int
	// Released 被降级（读面释放）的会话。
	Released []string
}

// Archiver 增量归档出口（宿主显式装配才生效）。
type Archiver struct {
	pool    *pgxpool.Pool
	sink    ArchiveSink
	policy  ArchivePolicy
	judge   TerminalJudge
	guard   CompactGuard
	release SessionReleaser
	tenant  string
	now     func() time.Time
}

// NewArchiver 构造归档出口。
//
// pool / sink 不得为 nil（装配期编程错误，fail fast——与 NewTailCursorStore
// 同口径）：没有归档桶却跑归档 = 静默丢数据。
//
// judge / guard / release 缺省为 nil，含义见各自的接口注释（judge 缺省 ⇒
// 没有任何行被判终态 ⇒ 永不清理；guard 缺省 ⇒ 无安全点 ⇒ 事件行永不清理）。
func NewArchiver(pool *pgxpool.Pool, sink ArchiveSink, policy ArchivePolicy) *Archiver {
	if pool == nil {
		panic("pgstore: Archiver 需要连接池（nil pool 无从读写）")
	}
	if sink == nil {
		panic("pgstore: Archiver 需要归档桶（nil sink 会静默丢数据）")
	}
	return &Archiver{pool: pool, sink: sink, policy: policy}
}

// WithJudge 装配终态判定面。
func (a *Archiver) WithJudge(j TerminalJudge) *Archiver {
	a.judge = j
	return a
}

// WithCompactGuard 装配安全压缩点（事件面清理的前置条件）。
func (a *Archiver) WithCompactGuard(g CompactGuard) *Archiver {
	a.guard = g
	return a
}

// WithSessionReleaser 装配会话归档后的读面降级钩子。
func (a *Archiver) WithSessionReleaser(r SessionReleaser) *Archiver {
	a.release = r
	return a
}

// WithTenant 限定归档的租户（每个租户一条独立归档流与游标）。
func (a *Archiver) WithTenant(tenantID string) *Archiver {
	a.tenant = tenantID
	return a
}

// WithClock 注入时钟（保留期判定的「此刻」；缺省读数据库时钟）。
func (a *Archiver) WithClock(now func() time.Time) *Archiver {
	if now != nil {
		a.now = now
	}
	return a
}

// batchSize 单批条数（缺省 100）。
func (a *Archiver) batchSize() int {
	if a.policy.BatchSize > 0 {
		return a.policy.BatchSize
	}
	return 100
}

// dbNow 当前时刻：注入时钟优先，否则读数据库 clock_timestamp（跨节点共享的
// 事实——与本包的租约/认领同一纪律）。
func (a *Archiver) dbNow(ctx context.Context) (time.Time, error) {
	if a.now != nil {
		return a.now(), nil
	}
	var t time.Time
	if err := a.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&t); err != nil {
		return time.Time{}, errors.Wrap(err, "pgstore: 读数据库时间失败")
	}
	return t, nil
}

// Run 跑一轮归档：导出（按游标批量）+ 清理（终态且超期且已归档）。
//
// 幂等可重跑：同一轮跑两次，第二次没有新数据可导出、也没有已删的行可再删。
func (a *Archiver) Run(ctx context.Context) (ArchiveStats, error) {
	stats := ArchiveStats{
		Exported: map[ArchiveSurface]int{},
		Cleaned:  map[ArchiveSurface]int{},
	}
	events, err := a.ExportEvents(ctx)
	if err != nil {
		return stats, err
	}
	stats.Exported[ArchiveSurfaceEvent] = events
	snapshots, err := a.ExportSnapshots(ctx)
	if err != nil {
		return stats, err
	}
	stats.Exported[ArchiveSurfaceSnapshot] = snapshots
	tasks, err := a.ExportTasks(ctx)
	if err != nil {
		return stats, err
	}
	stats.Exported[ArchiveSurfaceTask] = tasks

	cleanedEvents, released, err := a.CleanupEvents(ctx)
	if err != nil {
		return stats, err
	}
	stats.Cleaned[ArchiveSurfaceEvent] = cleanedEvents
	stats.Released = released
	cleanedSnapshots, err := a.CleanupSnapshots(ctx)
	if err != nil {
		return stats, err
	}
	stats.Cleaned[ArchiveSurfaceSnapshot] = cleanedSnapshots
	cleanedTasks, err := a.CleanupTasks(ctx)
	if err != nil {
		return stats, err
	}
	stats.Cleaned[ArchiveSurfaceTask] = cleanedTasks
	return stats, nil
}

// ── 事件面 ────────────────────────────────────────────────────────────────

// eventRow 一行事件（导出与清理共用的读形态）。
type eventRow struct {
	id         int64
	sessionID  string
	payload    []byte
	occurredAt time.Time
}

// ExportEvents 导出事件面的一批（按数值游标）。
//
// 顺序：写归档桶（幂等）→ 落墓碑 + 推进游标（同一事务）。⇒ 归档桶写成功但
// 事务失败 ⇒ 重跑写同样的 Key（覆盖写）⇒ 不重复。
func (a *Archiver) ExportEvents(ctx context.Context) (int, error) {
	cursor, err := a.loadNumericCursor(ctx, ArchiveSurfaceEvent)
	if err != nil {
		return 0, err
	}
	rows, err := a.readEventBatch(ctx, cursor, a.batchSize())
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for _, row := range rows {
		rec := ArchiveRecord{
			Surface:    ArchiveSurfaceEvent,
			Key:        a.archiveKey(ArchiveSurfaceEvent, row.id),
			Tenant:     a.tenant,
			Payload:    row.payload,
			OccurredAt: row.occurredAt,
		}
		if err := a.sink.Write(ctx, rec); err != nil {
			return 0, errors.Wrap(err, "pgstore: 写归档桶失败", "key", rec.Key)
		}
	}
	maxID := rows[len(rows)-1].id
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range rows {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceEvent, a.archiveKey(ArchiveSurfaceEvent, row.id),
				a.tenant, row.payload, row.occurredAt); err != nil {
				return err
			}
		}
		return saveNumericCursor(ctx, tx, a.surfaceKey(ArchiveSurfaceEvent), maxID)
	})
	if err != nil {
		return 0, err
	}
	return len(rows), nil
}

// readEventBatch 读一批事件（id > cursor，按 id 升序）。
func (a *Archiver) readEventBatch(ctx context.Context, cursor int64, limit int) ([]eventRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT id, session_id, payload, occurred_at
		   FROM pgref_event
		  WHERE tenant = $1 AND id > $2
		  ORDER BY id
		  LIMIT $3`,
		a.tenant, cursor, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读事件批次失败")
	}
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var r eventRow
		if err := rows.Scan(&r.id, &r.sessionID, &r.payload, &r.occurredAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析事件行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读事件批次失败")
	}
	return out, nil
}

// CleanupEvents 清理事件面（只删可归档的行）。
//
// 判据（逐条对应 docs/RETENTION.md）：
//
//   - 已在安全压缩点之下（未被消费完的窗口不动）；
//   - 已导出（游标已过 ⇒ 归档桶与墓碑里都有）；
//   - 会话已终态（判定面给的结论；判定面缺省 ⇒ 一行都不清）；
//   - 会话终态时刻 + 保留期已到（终态时刻未知 ⇒ 不清：保留期无从起算）。
func (a *Archiver) CleanupEvents(ctx context.Context) (int, []string, error) {
	if a.judge == nil {
		return 0, nil, errors.New("pgstore: 事件面清理缺终态判定面（未装配 TerminalJudge）——不猜")
	}
	safe, err := a.safePoint(ctx)
	if err != nil {
		return 0, nil, err
	}
	if safe == 0 {
		// 无安全点（没有登记任何消费者）⇒ 不删事件（fail-closed：宁可留，
		// 不可静默丢帧）。
		return 0, nil, nil
	}
	cursor, err := a.loadNumericCursor(ctx, ArchiveSurfaceEvent)
	if err != nil {
		return 0, nil, err
	}
	upper := cursor
	if int64(safe) < upper {
		upper = int64(safe)
	}
	if upper <= 0 {
		return 0, nil, nil
	}
	// 清理进度游标（runtime#260）：从上次扫到的行之后接着扫，扫到窗口末尾
	// 绕回队头——队头一批清不了的行不会把其后已超期的行永久挡住。
	after, err := a.loadCleanupNumericCursor(ctx, ArchiveSurfaceEvent)
	if err != nil {
		return 0, nil, err
	}
	rows, err := a.readEventCleanupBatch(ctx, after, upper)
	if err != nil {
		return 0, nil, err
	}
	if len(rows) == 0 {
		if after == 0 {
			return 0, nil, nil
		}
		// 窗口内已经扫完（或已删空）⇒ 进度归零，下一轮从队头重新开始。
		if err := a.saveCleanupPos(ctx, ArchiveSurfaceEvent, 0); err != nil {
			return 0, nil, err
		}
		return 0, nil, nil
	}
	next := rows[len(rows)-1].id
	now, err := a.dbNow(ctx)
	if err != nil {
		return 0, nil, err
	}
	// 逐会话判终态（同一会话只判一次）。
	term := make(map[string]Terminal)
	for _, row := range rows {
		if _, ok := term[row.sessionID]; ok {
			continue
		}
		t, err := a.judge.SessionTerminal(ctx, row.sessionID)
		if err != nil {
			return 0, nil, errors.Wrap(err, "pgstore: 判会话终态失败", "session", row.sessionID)
		}
		term[row.sessionID] = t
	}
	var doomed []eventRow
	for _, row := range rows {
		t := term[row.sessionID]
		if !t.Terminal || t.EndedAt.IsZero() {
			continue
		}
		if t.EndedAt.Add(a.policy.EventRetention).After(now) {
			continue
		}
		doomed = append(doomed, row)
	}
	if len(doomed) == 0 {
		// 本批没有可清的行 ⇒ 进度游标照样前进（不前进 ⇒ 队头阻塞复发）。
		if err := a.saveCleanupPos(ctx, ArchiveSurfaceEvent, next); err != nil {
			return 0, nil, err
		}
		return 0, nil, nil
	}
	ids := make([]int64, 0, len(doomed))
	for _, row := range doomed {
		ids = append(ids, row.id)
	}
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range doomed {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceEvent, a.archiveKey(ArchiveSurfaceEvent, row.id),
				a.tenant, row.payload, row.occurredAt); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx,
			`DELETE FROM pgref_event WHERE tenant = $1 AND id = ANY($2)`, a.tenant, ids)
		if err != nil {
			return errors.Wrap(err, "pgstore: 清理事件行失败")
		}
		if int(tag.RowsAffected()) != len(ids) {
			return errors.Newf("pgstore: 清理事件行数不符（目标 %d，删掉 %d）", len(ids), tag.RowsAffected())
		}
		return saveCleanupPosTx(ctx, tx, a.surfaceKey(ArchiveSurfaceEvent), next)
	})
	if err != nil {
		return 0, nil, err
	}
	released := a.releaseArchivedSessions(ctx, doomed)
	return len(doomed), released, nil
}

// readEventCleanupBatch 读一批清理候选事件：从进度游标之后接着扫（keyset
// 窗口 after < id ≤ upper），窗口内已无行 ⇒ 绕回队头重扫一轮。
func (a *Archiver) readEventCleanupBatch(ctx context.Context, after, upper int64) ([]eventRow, error) {
	start := numericCleanupStart(after, upper)
	rows, err := a.readEventBatchUpTo(ctx, start, upper, a.batchSize())
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 && start > 0 {
		// 进度游标之后没有行了（一轮扫到末尾）⇒ 绕回队头重新开始。
		return a.readEventBatchUpTo(ctx, 0, upper, a.batchSize())
	}
	return rows, nil
}

// readEventBatchUpTo 读一批事件（after < id ≤ upper，按 id 升序）。
func (a *Archiver) readEventBatchUpTo(ctx context.Context, after, upper int64, limit int) ([]eventRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT id, session_id, payload, occurred_at
		   FROM pgref_event
		  WHERE tenant = $1 AND id > $2 AND id <= $3
		  ORDER BY id
		  LIMIT $4`,
		a.tenant, after, upper, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读事件批次失败")
	}
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var r eventRow
		if err := rows.Scan(&r.id, &r.sessionID, &r.payload, &r.occurredAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析事件行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读事件批次失败")
	}
	return out, nil
}

// releaseArchivedSessions 会话的事件行被清空后，通知宿主降级读面。
//
// 只有**整会话清空**才释放（还剩帧 ⇒ 读面仍有内容，降级会造出假视图）。
func (a *Archiver) releaseArchivedSessions(ctx context.Context, doomed []eventRow) []string {
	if a.release == nil {
		return nil
	}
	sessions := make(map[string]bool)
	for _, row := range doomed {
		sessions[row.sessionID] = true
	}
	var released []string
	for sid := range sessions {
		var remain int64
		err := a.pool.QueryRow(ctx,
			`SELECT count(*) FROM pgref_event WHERE tenant = $1 AND session_id = $2`,
			a.tenant, sid).Scan(&remain)
		if err != nil {
			// 读不出来 ⇒ 不释放（降级失败不许假装成功）。
			continue
		}
		if remain != 0 {
			continue
		}
		if err := a.release.ReleaseSession(ctx, sid); err != nil {
			continue
		}
		released = append(released, sid)
	}
	return released
}

// safePoint 安全压缩点：guard 缺省 ⇒ 无安全点（0）⇒ 事件面不清理。
func (a *Archiver) safePoint(ctx context.Context) (uint64, error) {
	if a.guard == nil {
		return 0, nil
	}
	p, err := a.guard.SafePoint(ctx)
	if err != nil {
		return 0, errors.Wrap(err, "pgstore: 读安全压缩点失败")
	}
	return p, nil
}

// ── 快照面 ────────────────────────────────────────────────────────────────

// snapshotRow 一行快照。
type snapshotRow struct {
	runID     string
	seq       int64
	status    string
	done      []string
	fields    string
	updatedAt time.Time
}

// ExportSnapshots 导出快照面的一批（按键游标）。
func (a *Archiver) ExportSnapshots(ctx context.Context) (int, error) {
	cursor, err := a.loadKeyCursor(ctx, ArchiveSurfaceSnapshot)
	if err != nil {
		return 0, err
	}
	rows, err := a.readSnapshotBatch(ctx, cursor, a.batchSize())
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for _, row := range rows {
		payload := encodeSnapshotRow(row)
		rec := ArchiveRecord{
			Surface:    ArchiveSurfaceSnapshot,
			Key:        a.archiveKey(ArchiveSurfaceSnapshot, row.runID),
			Tenant:     a.tenant,
			Payload:    payload,
			OccurredAt: row.updatedAt,
		}
		if err := a.sink.Write(ctx, rec); err != nil {
			return 0, errors.Wrap(err, "pgstore: 写归档桶失败", "key", rec.Key)
		}
	}
	last := rows[len(rows)-1].runID
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range rows {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceSnapshot, a.archiveKey(ArchiveSurfaceSnapshot, row.runID),
				a.tenant, encodeSnapshotRow(row), row.updatedAt); err != nil {
				return err
			}
		}
		return saveKeyCursor(ctx, tx, a.surfaceKey(ArchiveSurfaceSnapshot), last)
	})
	if err != nil {
		return 0, err
	}
	return len(rows), nil
}

// readSnapshotBatch 读一批快照（run_id > cursor，按 run_id 升序）。
func (a *Archiver) readSnapshotBatch(ctx context.Context, cursor string, limit int) ([]snapshotRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT run_id, seq, status, done, fields, updated_at
		   FROM pgref_snapshot
		  WHERE run_id > $1
		  ORDER BY run_id
		  LIMIT $2`,
		cursor, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读快照批次失败")
	}
	defer rows.Close()
	var out []snapshotRow
	for rows.Next() {
		var r snapshotRow
		if err := rows.Scan(&r.runID, &r.seq, &r.status, &r.done, &r.fields, &r.updatedAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析快照行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读快照批次失败")
	}
	return out, nil
}

// CleanupSnapshots 清理快照面（终态 + 已导出 + 已过保留期）。
//
// 「快照随会话归档」：会话/运行终态后，快照行随保留期到点被清走（内容留在
// 墓碑与归档桶里）。
func (a *Archiver) CleanupSnapshots(ctx context.Context) (int, error) {
	if a.judge == nil {
		return 0, errors.New("pgstore: 快照面清理缺终态判定面（未装配 TerminalJudge）——不猜")
	}
	cursor, err := a.loadKeyCursor(ctx, ArchiveSurfaceSnapshot)
	if err != nil {
		return 0, err
	}
	if cursor == "" {
		return 0, nil
	}
	// 清理进度游标（runtime#260）：从上次扫到的键之后接着扫，扫到导出上界
	// 绕回队头——队头一批清不了的行不会把其后已超期的行永久挡住。
	after, err := a.loadCleanupKeyCursor(ctx, ArchiveSurfaceSnapshot)
	if err != nil {
		return 0, err
	}
	rows, err := a.readSnapshotCleanupBatch(ctx, after, cursor)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		if after == "" {
			return 0, nil
		}
		// 窗口内已经扫完（或已删空）⇒ 进度归零，下一轮从队头重新开始。
		if err := a.saveCleanupKey(ctx, ArchiveSurfaceSnapshot, ""); err != nil {
			return 0, err
		}
		return 0, nil
	}
	next := rows[len(rows)-1].runID
	now, err := a.dbNow(ctx)
	if err != nil {
		return 0, err
	}
	var doomed []snapshotRow
	for _, row := range rows {
		t, err := a.judge.RunTerminal(ctx, row.runID)
		if err != nil {
			return 0, errors.Wrap(err, "pgstore: 判运行终态失败", "run", row.runID)
		}
		if !t.Terminal || t.EndedAt.IsZero() {
			continue
		}
		if t.EndedAt.Add(a.policy.SnapshotRetention).After(now) {
			continue
		}
		doomed = append(doomed, row)
	}
	if len(doomed) == 0 {
		// 本批没有可清的行 ⇒ 进度游标照样前进（不前进 ⇒ 队头阻塞复发）。
		if err := a.saveCleanupKey(ctx, ArchiveSurfaceSnapshot, next); err != nil {
			return 0, err
		}
		return 0, nil
	}
	keys := make([]string, 0, len(doomed))
	for _, row := range doomed {
		keys = append(keys, row.runID)
	}
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range doomed {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceSnapshot, a.archiveKey(ArchiveSurfaceSnapshot, row.runID),
				a.tenant, encodeSnapshotRow(row), row.updatedAt); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx,
			`DELETE FROM pgref_snapshot WHERE run_id = ANY($1)`, keys)
		if err != nil {
			return errors.Wrap(err, "pgstore: 清理快照行失败")
		}
		if int(tag.RowsAffected()) != len(keys) {
			return errors.Newf("pgstore: 清理快照行数不符（目标 %d，删掉 %d）", len(keys), tag.RowsAffected())
		}
		return saveCleanupKeyTx(ctx, tx, a.surfaceKey(ArchiveSurfaceSnapshot), next)
	})
	if err != nil {
		return 0, err
	}
	return len(doomed), nil
}

// readSnapshotCleanupBatch 读一批清理候选快照：从进度游标之后接着扫（keyset
// 窗口 after < run_id ≤ upper），窗口内已无行 ⇒ 绕回队头重扫一轮。
func (a *Archiver) readSnapshotCleanupBatch(ctx context.Context, after, upper string) ([]snapshotRow, error) {
	start := keyCleanupStart(after, upper)
	rows, err := a.readSnapshotBatchUpTo(ctx, start, upper, a.batchSize())
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 && start != "" {
		// 进度游标之后没有行了（一轮扫到末尾）⇒ 绕回队头重新开始。
		return a.readSnapshotBatchUpTo(ctx, "", upper, a.batchSize())
	}
	return rows, nil
}

// readSnapshotBatchUpTo 读一批快照（after < run_id ≤ upper，after 为空串 =
// 不设下界）。
func (a *Archiver) readSnapshotBatchUpTo(ctx context.Context, after, upper string, limit int) ([]snapshotRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT run_id, seq, status, done, fields, updated_at
		   FROM pgref_snapshot
		  WHERE ($1 = '' OR run_id > $1) AND run_id <= $2
		  ORDER BY run_id
		  LIMIT $3`,
		after, upper, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读快照批次失败")
	}
	defer rows.Close()
	var out []snapshotRow
	for rows.Next() {
		var r snapshotRow
		if err := rows.Scan(&r.runID, &r.seq, &r.status, &r.done, &r.fields, &r.updatedAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析快照行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读快照批次失败")
	}
	return out, nil
}

// ── 任务面 ────────────────────────────────────────────────────────────────

// ExportTasks 导出任务面的一批（按键游标）。
func (a *Archiver) ExportTasks(ctx context.Context) (int, error) {
	cursor, err := a.loadKeyCursor(ctx, ArchiveSurfaceTask)
	if err != nil {
		return 0, err
	}
	rows, err := a.readTaskBatch(ctx, cursor, a.batchSize())
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for _, row := range rows {
		payload := encodeTaskRow(row)
		rec := ArchiveRecord{
			Surface:    ArchiveSurfaceTask,
			Key:        a.archiveKey(ArchiveSurfaceTask, row.id),
			Tenant:     a.tenant,
			Payload:    payload,
			OccurredAt: row.updatedAt,
		}
		if err := a.sink.Write(ctx, rec); err != nil {
			return 0, errors.Wrap(err, "pgstore: 写归档桶失败", "key", rec.Key)
		}
	}
	last := rows[len(rows)-1].id
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range rows {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceTask, a.archiveKey(ArchiveSurfaceTask, row.id),
				a.tenant, encodeTaskRow(row), row.updatedAt); err != nil {
				return err
			}
		}
		return saveKeyCursor(ctx, tx, a.surfaceKey(ArchiveSurfaceTask), last)
	})
	if err != nil {
		return 0, err
	}
	return len(rows), nil
}

// taskRow 一行任务（导出与清理共用的读形态）。
type taskRow struct {
	id        string
	title     string
	deps      []string
	state     string
	owner     *string
	token     *string
	fence     int64
	until     *time.Time
	seq       int64
	runID     string
	tenant    string
	updatedAt time.Time
}

// readTaskBatch 读一批任务（id > cursor，按 id 升序）。
func (a *Archiver) readTaskBatch(ctx context.Context, cursor string, limit int) ([]taskRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT id, title, deps, state, owner, token, fence, until, seq, run_id, tenant, updated_at
		   FROM pgref_board_task
		  WHERE id > $1
		  ORDER BY id
		  LIMIT $2`,
		cursor, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务批次失败")
	}
	defer rows.Close()
	var out []taskRow
	for rows.Next() {
		var r taskRow
		if err := rows.Scan(&r.id, &r.title, &r.deps, &r.state, &r.owner, &r.token, &r.fence,
			&r.until, &r.seq, &r.runID, &r.tenant, &r.updatedAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析任务行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务批次失败")
	}
	return out, nil
}

// CleanupTasks 清理任务面（终态 + 已导出 + 已过保留期 + 所属运行已终态）。
//
// 「不破坏活跃运行」：任务所属的运行还在跑 ⇒ 不清（哪怕任务本身已 done）。
func (a *Archiver) CleanupTasks(ctx context.Context) (int, error) {
	if a.judge == nil {
		return 0, errors.New("pgstore: 任务面清理缺终态判定面（未装配 TerminalJudge）——不猜")
	}
	cursor, err := a.loadKeyCursor(ctx, ArchiveSurfaceTask)
	if err != nil {
		return 0, err
	}
	if cursor == "" {
		return 0, nil
	}
	// 清理进度游标（runtime#260）：从上次扫到的键之后接着扫，扫到导出上界
	// 绕回队头——队头一批清不了的行不会把其后已超期的行永久挡住。
	after, err := a.loadCleanupKeyCursor(ctx, ArchiveSurfaceTask)
	if err != nil {
		return 0, err
	}
	rows, err := a.readTaskCleanupBatch(ctx, after, cursor)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		if after == "" {
			return 0, nil
		}
		// 窗口内已经扫完（或已删空）⇒ 进度归零，下一轮从队头重新开始。
		if err := a.saveCleanupKey(ctx, ArchiveSurfaceTask, ""); err != nil {
			return 0, err
		}
		return 0, nil
	}
	next := rows[len(rows)-1].id
	now, err := a.dbNow(ctx)
	if err != nil {
		return 0, err
	}
	var doomed []taskRow
	for _, row := range rows {
		if row.state != string(taskboard.StateDone) {
			continue
		}
		if row.runID != "" {
			t, err := a.judge.RunTerminal(ctx, row.runID)
			if err != nil {
				return 0, errors.Wrap(err, "pgstore: 判运行终态失败", "run", row.runID)
			}
			if !t.Terminal {
				continue // 活跃运行 ⇒ 不清
			}
		}
		if row.updatedAt.Add(a.policy.TaskRetention).After(now) {
			continue
		}
		doomed = append(doomed, row)
	}
	if len(doomed) == 0 {
		// 本批没有可清的行 ⇒ 进度游标照样前进（不前进 ⇒ 队头阻塞复发）。
		if err := a.saveCleanupKey(ctx, ArchiveSurfaceTask, next); err != nil {
			return 0, err
		}
		return 0, nil
	}
	ids := make([]string, 0, len(doomed))
	for _, row := range doomed {
		ids = append(ids, row.id)
	}
	err = runTx(ctx, a.pool, func(tx pgx.Tx) error {
		for _, row := range doomed {
			if err := insertTombstone(ctx, tx, ArchiveSurfaceTask, a.archiveKey(ArchiveSurfaceTask, row.id),
				a.tenant, encodeTaskRow(row), row.updatedAt); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx,
			`DELETE FROM pgref_board_task WHERE id = ANY($1)`, ids)
		if err != nil {
			return errors.Wrap(err, "pgstore: 清理任务行失败")
		}
		if int(tag.RowsAffected()) != len(ids) {
			return errors.Newf("pgstore: 清理任务行数不符（目标 %d，删掉 %d）", len(ids), tag.RowsAffected())
		}
		return saveCleanupKeyTx(ctx, tx, a.surfaceKey(ArchiveSurfaceTask), next)
	})
	if err != nil {
		return 0, err
	}
	return len(doomed), nil
}

// readTaskCleanupBatch 读一批清理候选任务：从进度游标之后接着扫（keyset
// 窗口 after < id ≤ upper，只取终态行），窗口内已无行 ⇒ 绕回队头重扫一轮。
func (a *Archiver) readTaskCleanupBatch(ctx context.Context, after, upper string) ([]taskRow, error) {
	start := keyCleanupStart(after, upper)
	rows, err := a.readTaskBatchUpTo(ctx, start, upper, a.batchSize())
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 && start != "" {
		// 进度游标之后没有行了（一轮扫到末尾）⇒ 绕回队头重新开始。
		return a.readTaskBatchUpTo(ctx, "", upper, a.batchSize())
	}
	return rows, nil
}

// readTaskBatchUpTo 读一批任务（after < id ≤ upper，只取终态行；after 为空串
// = 不设下界）。
func (a *Archiver) readTaskBatchUpTo(ctx context.Context, after, upper string, limit int) ([]taskRow, error) {
	rows, err := a.pool.Query(ctx,
		`SELECT id, title, deps, state, owner, token, fence, until, seq, run_id, tenant, updated_at
		   FROM pgref_board_task
		  WHERE ($1 = '' OR id > $1) AND id <= $2 AND state = 'done'
		  ORDER BY id
		  LIMIT $3`,
		after, upper, int64(limit))
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务批次失败")
	}
	defer rows.Close()
	var out []taskRow
	for rows.Next() {
		var r taskRow
		if err := rows.Scan(&r.id, &r.title, &r.deps, &r.state, &r.owner, &r.token, &r.fence,
			&r.until, &r.seq, &r.runID, &r.tenant, &r.updatedAt); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析任务行失败")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读任务批次失败")
	}
	return out, nil
}

// ── 游标 / 墓碑 / 键 ───────────────────────────────────────────────────────

// archiveKey 归档幂等键：长度前缀 + 面 + 租户 + 行主键。
//
// 长度前缀保证不同 (面, 租户, 主键) 组合拼不出同一个键（键里出现任何分隔符
// 都不影响单射）——与 tenantCursorKey 同款纪律。
func (a *Archiver) archiveKey(surface ArchiveSurface, id any) string {
	var raw string
	switch v := id.(type) {
	case int64:
		raw = strconv.FormatInt(v, 10)
	case string:
		raw = v
	default:
		raw = ""
	}
	return strconv.Itoa(len(string(surface))) + ":" + string(surface) +
		strconv.Itoa(len(a.tenant)) + ":" + a.tenant + raw
}

// loadNumericCursor 读数值游标（事件面）。
func (a *Archiver) loadNumericCursor(ctx context.Context, surface ArchiveSurface) (int64, error) {
	var pos int64
	err := a.pool.QueryRow(ctx,
		`SELECT cursor_pos FROM pgref_archive_cursor WHERE surface = $1`,
		a.surfaceKey(surface)).Scan(&pos)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.Wrap(err, "pgstore: 读归档游标失败", "surface", string(surface))
	}
	return pos, nil
}

// loadKeyCursor 读键游标（快照面 / 任务面）。
func (a *Archiver) loadKeyCursor(ctx context.Context, surface ArchiveSurface) (string, error) {
	var key string
	err := a.pool.QueryRow(ctx,
		`SELECT cursor_key FROM pgref_archive_cursor WHERE surface = $1`,
		a.surfaceKey(surface)).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", errors.Wrap(err, "pgstore: 读归档游标失败", "surface", string(surface))
	}
	return key, nil
}

// saveNumericCursor 推进数值游标（单调不减：GREATEST 吸收回退写）。
//
// surfaceKey 是游标行键（面 + 租户）——与读面同一条键（写读不同键 ⇒ 游标
// 永远读回 0 ⇒ 每轮都重导一遍）。
func saveNumericCursor(ctx context.Context, tx pgx.Tx, surfaceKey string, pos int64) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO pgref_archive_cursor (surface, cursor_pos, cursor_key)
		 VALUES ($1, $2, '')
		 ON CONFLICT (surface) DO UPDATE
		   SET cursor_pos = GREATEST(pgref_archive_cursor.cursor_pos, EXCLUDED.cursor_pos),
		       updated_at = clock_timestamp()
		   WHERE pgref_archive_cursor.cursor_pos < EXCLUDED.cursor_pos`,
		surfaceKey, pos)
	if err != nil {
		return errors.Wrap(err, "pgstore: 推进归档游标失败", "surface", surfaceKey)
	}
	return nil
}

// saveKeyCursor 推进键游标（单调不减：GREATEST 吸收回退写）。
func saveKeyCursor(ctx context.Context, tx pgx.Tx, surfaceKey, key string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO pgref_archive_cursor (surface, cursor_pos, cursor_key)
		 VALUES ($1, 0, $2)
		 ON CONFLICT (surface) DO UPDATE
		   SET cursor_key = GREATEST(pgref_archive_cursor.cursor_key, EXCLUDED.cursor_key),
		       updated_at = clock_timestamp()
		   WHERE pgref_archive_cursor.cursor_key < EXCLUDED.cursor_key`,
		surfaceKey, key)
	if err != nil {
		return errors.Wrap(err, "pgstore: 推进归档游标失败", "surface", surfaceKey)
	}
	return nil
}

// numericCleanupStart 规范数值键清理扫描的起点：进度游标已经落在窗口之外
// （≥ upper）⇒ 绕回 0（从队头重新开始一轮）；否则从游标之后接着扫。
func numericCleanupStart(after, upper int64) int64 {
	if after < 0 || after >= upper {
		return 0
	}
	return after
}

// keyCleanupStart 规范字典序键清理扫描的起点（口径同 numericCleanupStart）。
func keyCleanupStart(after, upper string) string {
	if after == "" || after >= upper {
		return ""
	}
	return after
}

// loadCleanupNumericCursor 读清理进度游标（数值键面：事件面）。
//
// 与导出游标不同，清理进度游标**不单调**：它只记录「本轮清理扫到哪一行」，
// 扫到窗口末尾就绕回 0（见 numericCleanupStart）；未命中 = 0（从队头开始）。
func (a *Archiver) loadCleanupNumericCursor(ctx context.Context, surface ArchiveSurface) (int64, error) {
	var pos int64
	err := a.pool.QueryRow(ctx,
		`SELECT cleanup_pos FROM pgref_archive_cursor WHERE surface = $1`,
		a.surfaceKey(surface)).Scan(&pos)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.Wrap(err, "pgstore: 读清理进度游标失败", "surface", string(surface))
	}
	return pos, nil
}

// loadCleanupKeyCursor 读清理进度游标（字典序键面：快照面 / 任务面）。
func (a *Archiver) loadCleanupKeyCursor(ctx context.Context, surface ArchiveSurface) (string, error) {
	var key string
	err := a.pool.QueryRow(ctx,
		`SELECT cleanup_key FROM pgref_archive_cursor WHERE surface = $1`,
		a.surfaceKey(surface)).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", errors.Wrap(err, "pgstore: 读清理进度游标失败", "surface", string(surface))
	}
	return key, nil
}

// saveCleanupPos 保存清理进度游标（独立事务）。
func (a *Archiver) saveCleanupPos(ctx context.Context, surface ArchiveSurface, pos int64) error {
	return runTx(ctx, a.pool, func(tx pgx.Tx) error {
		return saveCleanupPosTx(ctx, tx, a.surfaceKey(surface), pos)
	})
}

// saveCleanupKey 保存清理进度游标（独立事务）。
func (a *Archiver) saveCleanupKey(ctx context.Context, surface ArchiveSurface, key string) error {
	return runTx(ctx, a.pool, func(tx pgx.Tx) error {
		return saveCleanupKeyTx(ctx, tx, a.surfaceKey(surface), key)
	})
}

// saveCleanupPosTx 保存数值键清理进度游标。
//
// 与导出游标（saveNumericCursor 的 GREATEST）不同：清理进度**可前进也可绕回
// 0** ⇒ 直接覆盖写，不做单调吸收（吸收回退写会让绕回失效 ⇒ 队头阻塞复发）。
func saveCleanupPosTx(ctx context.Context, tx pgx.Tx, surfaceKey string, pos int64) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO pgref_archive_cursor (surface, cleanup_pos)
		 VALUES ($1, $2)
		 ON CONFLICT (surface) DO UPDATE
		   SET cleanup_pos = EXCLUDED.cleanup_pos,
		       updated_at = clock_timestamp()`,
		surfaceKey, pos)
	if err != nil {
		return errors.Wrap(err, "pgstore: 保存清理进度游标失败", "surface", surfaceKey)
	}
	return nil
}

// saveCleanupKeyTx 保存字典序键清理进度游标（覆盖写，口径同 saveCleanupPosTx）。
func saveCleanupKeyTx(ctx context.Context, tx pgx.Tx, surfaceKey, key string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO pgref_archive_cursor (surface, cleanup_key)
		 VALUES ($1, $2)
		 ON CONFLICT (surface) DO UPDATE
		   SET cleanup_key = EXCLUDED.cleanup_key,
		       updated_at = clock_timestamp()`,
		surfaceKey, key)
	if err != nil {
		return errors.Wrap(err, "pgstore: 保存清理进度游标失败", "surface", surfaceKey)
	}
	return nil
}

// surfaceKey 游标行键：面 + 租户（每个租户一条独立归档流与游标）。
func (a *Archiver) surfaceKey(surface ArchiveSurface) string {
	return string(surface) + "|" + strconv.Itoa(len(a.tenant)) + ":" + a.tenant
}

// insertTombstone 落墓碑（主键去重 ⇒ 重跑不重复）。
func insertTombstone(ctx context.Context, tx pgx.Tx, surface ArchiveSurface, key, tenant string, payload []byte, at time.Time) error {
	var occurred any
	if !at.IsZero() {
		occurred = at
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO pgref_archive_tombstone (surface, key, tenant, payload, archived_at)
		 VALUES ($1, $2, $3, $4, COALESCE($5, clock_timestamp()))
		 ON CONFLICT (surface, key) DO NOTHING`,
		string(surface), key, tenant, payload, occurred)
	if err != nil {
		return errors.Wrap(err, "pgstore: 落归档墓碑失败", "surface", string(surface), "key", key)
	}
	return nil
}

// snapshotArchivePayload 快照行归档载荷的 JSON 形状（字段顺序即输出顺序）。
type snapshotArchivePayload struct {
	RunID     string `json:"run_id"`
	Seq       int64  `json:"seq"`
	Status    string `json:"status"`
	UpdatedAt string `json:"updated_at"`
}

// taskArchivePayload 任务行归档载荷的 JSON 形状（字段顺序即输出顺序）。
type taskArchivePayload struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	State     string `json:"state"`
	RunID     string `json:"run_id"`
	Seq       int64  `json:"seq"`
	UpdatedAt string `json:"updated_at"`
}

// encodeSnapshotRow 快照行的归档编码（稳定 JSON 形状）。
//
// 走 encoding/json 转义而不是手工拼接：run_id / status 是外部文本，含引号、
// 反斜杠或换行时字符串拼接会产出非法 JSON（runtime#261）；载荷列是 BYTEA，
// 数据库不会替你校验 JSON ⇒ 坏字节会静默落进归档桶与墓碑。
func encodeSnapshotRow(r snapshotRow) []byte {
	return marshalArchivePayload(snapshotArchivePayload{
		RunID:     r.runID,
		Seq:       r.seq,
		Status:    r.status,
		UpdatedAt: r.updatedAt.UTC().Format(time.RFC3339Nano),
	})
}

// encodeTaskRow 任务行的归档编码（稳定 JSON 形状）。标题来自用户输入 ⇒ 必须
// 转义（runtime#261）。
func encodeTaskRow(r taskRow) []byte {
	return marshalArchivePayload(taskArchivePayload{
		ID:        r.id,
		Title:     r.title,
		State:     r.state,
		RunID:     r.runID,
		Seq:       r.seq,
		UpdatedAt: r.updatedAt.UTC().Format(time.RFC3339Nano),
	})
}

// marshalArchivePayload 归档载荷的 JSON 编码。
//
// 关闭 HTML 转义（标题里的 < > & 原样保留，与旧载荷字节口径一致）；载荷只由
// 字符串与整数组成，编码不可能失败——失败返回 nil，落库时 BYTEA NOT NULL /
// 归档桶会立刻拒，不会静默收下半个 JSON。
func marshalArchivePayload(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// ── 缺省实现：终态判定面 / 安全压缩点 ─────────────────────────────────────

// PGStatusJudge 从 PG 面判运行/会话终态（**缺省实现**，宿主可换）。
//
// 判据（机械可复核）：
//
//   - 运行状态：pgref_run.status（无行时回退 pgref_snapshot.status）；
//   - 状态 ∈ 终态集 ⇒ 终态（终态集由宿主装配期给定——终态词表是宿主的）；
//   - 终态时刻：pgref_snapshot.updated_at（无快照行时回退该运行的最后一条
//     事件时刻）；两者都拿不到 ⇒ 终态时刻未知 ⇒ 调用方按「保留期无从起算」
//     处理（fail-closed）；
//   - 会话终态 ⟺ 该会话的全部运行都终态；会话的运行集合 = 事件载荷里的
//     run_id（去重）。
type PGStatusJudge struct {
	pool     *pgxpool.Pool
	terminal map[string]bool
}

// NewPGStatusJudge 构造缺省终态判定面。terminalStatuses 是终态状态集
// （宿主词表；空集 ⇒ 没有任何状态算终态 ⇒ 永不清理，fail-closed）。
func NewPGStatusJudge(pool *pgxpool.Pool, terminalStatuses []string) *PGStatusJudge {
	set := make(map[string]bool, len(terminalStatuses))
	for _, s := range terminalStatuses {
		if s != "" {
			set[s] = true
		}
	}
	return &PGStatusJudge{pool: pool, terminal: set}
}

// RunTerminal 实现 TerminalJudge：运行是否已终态。
func (j *PGStatusJudge) RunTerminal(ctx context.Context, runID string) (Terminal, error) {
	if runID == "" {
		return Terminal{}, nil
	}
	var status string
	err := j.pool.QueryRow(ctx, `SELECT status FROM pgref_run WHERE id = $1`, runID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		err = j.pool.QueryRow(ctx, `SELECT status FROM pgref_snapshot WHERE run_id = $1`, runID).Scan(&status)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		// 没有状态行 ⇒ 无从判终态（fail-closed）。
		return Terminal{}, nil
	}
	if err != nil {
		return Terminal{}, errors.Wrap(err, "pgstore: 读运行状态失败", "run", runID)
	}
	ended, err := j.runEndedAt(ctx, runID)
	if err != nil {
		return Terminal{}, err
	}
	return Terminal{Terminal: j.terminal[status], EndedAt: ended}, nil
}

// runEndedAt 运行的终态时刻：快照面的末次写入时刻；无快照行时回退该运行的
// 最后一条事件时刻。
func (j *PGStatusJudge) runEndedAt(ctx context.Context, runID string) (time.Time, error) {
	var ended *time.Time
	err := j.pool.QueryRow(ctx, `SELECT updated_at FROM pgref_snapshot WHERE run_id = $1`, runID).Scan(&ended)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, errors.Wrap(err, "pgstore: 读运行终态时刻失败", "run", runID)
	}
	if ended != nil && !ended.IsZero() {
		return *ended, nil
	}
	var last *time.Time
	if err := j.pool.QueryRow(ctx,
		`SELECT max(occurred_at) FROM pgref_event WHERE payload->>'run_id' = $1`, runID).Scan(&last); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, nil
		}
		return time.Time{}, errors.Wrap(err, "pgstore: 读运行最后事件时刻失败", "run", runID)
	}
	if last == nil {
		return time.Time{}, nil
	}
	return *last, nil
}

// SessionTerminal 实现 TerminalJudge：会话是否已终态。
func (j *PGStatusJudge) SessionTerminal(ctx context.Context, sessionID string) (Terminal, error) {
	if sessionID == "" {
		return Terminal{}, nil
	}
	runs, err := j.sessionRuns(ctx, sessionID)
	if err != nil {
		return Terminal{}, err
	}
	if len(runs) == 0 {
		// 会话自身就是运行（任务 ID = 会话 ID 的形态）。
		t, err := j.RunTerminal(ctx, sessionID)
		if err != nil {
			return Terminal{}, err
		}
		return t, nil
	}
	var ended time.Time
	for _, runID := range runs {
		t, err := j.RunTerminal(ctx, runID)
		if err != nil {
			return Terminal{}, err
		}
		if !t.Terminal {
			return Terminal{}, nil
		}
		if t.EndedAt.After(ended) {
			ended = t.EndedAt
		}
	}
	return Terminal{Terminal: true, EndedAt: ended}, nil
}

// sessionRuns 会话的运行集合（事件载荷里的 run_id，去重且有序）。
func (j *PGStatusJudge) sessionRuns(ctx context.Context, sessionID string) ([]string, error) {
	rows, err := j.pool.Query(ctx,
		`SELECT DISTINCT payload->>'run_id'
		   FROM pgref_event
		  WHERE session_id = $1 AND payload ? 'run_id'`, sessionID)
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读会话运行集合失败", "session", sessionID)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var runID *string
		if err := rows.Scan(&runID); err != nil {
			return nil, errors.Wrap(err, "pgstore: 解析会话运行集合失败", "session", sessionID)
		}
		if runID != nil && *runID != "" {
			out = append(out, *runID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读会话运行集合失败", "session", sessionID)
	}
	return out, nil
}

// PGCompactGuard 安全压缩点 = 所有尾随消费者的最小游标（缺省实现）。
//
// 没有登记任何消费者 ⇒ 无安全点（0）⇒ 事件面不清理（fail-closed：宁可留，
// 不可静默丢帧）。
type PGCompactGuard struct {
	pool *pgxpool.Pool
}

// NewPGCompactGuard 构造缺省安全压缩点。
func NewPGCompactGuard(pool *pgxpool.Pool) *PGCompactGuard {
	return &PGCompactGuard{pool: pool}
}

// SafePoint 实现 CompactGuard。
func (g *PGCompactGuard) SafePoint(ctx context.Context) (uint64, error) {
	var min *int64
	if err := g.pool.QueryRow(ctx, `SELECT min(cursor_pos) FROM pgref_tail_cursor`).Scan(&min); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, errors.Wrap(err, "pgstore: 读尾随游标失败")
	}
	if min == nil {
		return 0, nil
	}
	return uint64(*min), nil
}

// 编译期锚点：缺省实现满足本包的两个判定接口。
var (
	_ TerminalJudge = (*PGStatusJudge)(nil)
	_ CompactGuard  = (*PGCompactGuard)(nil)
)
