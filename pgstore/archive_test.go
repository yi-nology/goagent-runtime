// archive_test.go —— 增量归档出口的真 PG 用例（issue #181）。
//
// # 覆盖的判据
//
//   - **导出幂等**：同一批事件导出两次 ⇒ 归档桶里是同一批 Key（覆盖写），
//     游标只前进一次；重跑不产生新记录；
//   - **清理不破坏活跃运行**：运行未终态 ⇒ 其事件行与任务行一行都不清；
//   - **重跑不重复**：墓碑表按 (面, Key) 去重 ⇒ 重跑不产生重复墓碑；
//   - **对账可回查**：清理掉的行在墓碑表里留有内容（不是物理消失）；
//   - **读面降级不假成功**：会话归档后读面被释放（trace 投影被回收），
//     读面**不假装**会话还在；
//   - **缺省不开启 / fail-closed**：未装配判定面 ⇒ 拒判（报错），未装配安全
//     压缩点 ⇒ 事件行一行都不清。
//
// # 环境
//
// 真 PG；无 GAK_PGREF_DSN 时显式 skip（requireDSN 写明起法），不伪造结果。
package pgstore

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yi-nology/goagent-kernel/eventbus"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/trace"
)

// memSink 归档桶替身（记录写过的键与载荷；同 Key 覆盖写 ⇒ 幂等）。
type memSink struct {
	mu      sync.Mutex
	records map[string]ArchiveRecord
	writes  int
}

func newMemSink() *memSink {
	return &memSink{records: map[string]ArchiveRecord{}}
}

func (s *memSink) Write(_ context.Context, rec ArchiveRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	s.records[rec.Key] = rec
	return nil
}

func (s *memSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

func (s *memSink) totalWrites() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

// archivePool 一个带全套参考表的独立 schema 连接池。
func archivePool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	admin := basePool(t, dsn)
	schema, err := NewSchema(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = DropSchema(ctx, admin, schema) })
	if err := EnsureSchema(ctx, admin, schema); err != nil {
		t.Fatal(err)
	}
	return schemaPool(t, dsn, schema)
}

// archiveFixture 归档用例的装配（池 + 事件面 + 任务面 + 归档出口 + 归档桶）。
type archiveFixture struct {
	pool   *pgxpool.Pool
	events *EventStore
	board  *BoardStore
	arch   *Archiver
	sink   *memSink
}

func newArchiveFixture(t *testing.T, dsn string, policy ArchivePolicy) *archiveFixture {
	t.Helper()
	pool := archivePool(t, dsn)
	sink := newMemSink()
	arch := NewArchiver(pool, sink, policy).
		WithJudge(NewPGStatusJudge(pool, []string{"succeeded", "failed", "cancelled", "timed_out"})).
		WithCompactGuard(NewPGCompactGuard(pool))
	return &archiveFixture{
		pool:   pool,
		events: NewEventStore(pool),
		board:  NewBoardStore(pool),
		arch:   arch,
		sink:   sink,
	}
}

// seedRun 写一条控制面运行记录（状态 + 代次）。
func (f *archiveFixture) seedRun(t *testing.T, runID, status string) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(),
		`INSERT INTO pgref_run (id, status, gen) VALUES ($1, $2, 1)
		 ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status`,
		runID, status); err != nil {
		t.Fatalf("写运行记录失败: %v", err)
	}
}

// publish 发一条事件（载荷带 run_id ⇒ 终态判定面认得它的运行）。
func (f *archiveFixture) publish(t *testing.T, sessionID, runID, typ string) uint64 {
	t.Helper()
	id, err := f.events.Insert(context.Background(), eventbus.Event{
		SessionID: sessionID,
		Type:      typ,
		Payload:   map[string]any{"run_id": runID},
	})
	if err != nil {
		t.Fatalf("发布事件失败: %v", err)
	}
	return id
}

// countEvents 事件行数（按会话）。
func (f *archiveFixture) countEvents(t *testing.T, sessionID string) int {
	t.Helper()
	var n int64
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pgref_event WHERE session_id = $1`, sessionID).Scan(&n); err != nil {
		t.Fatalf("数事件行失败: %v", err)
	}
	return int(n)
}

// countTombstones 墓碑行数（按面）。
func (f *archiveFixture) countTombstones(t *testing.T, surface ArchiveSurface) int {
	t.Helper()
	var n int64
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pgref_archive_tombstone WHERE surface = $1`, string(surface)).Scan(&n); err != nil {
		t.Fatalf("数墓碑失败: %v", err)
	}
	return int(n)
}

// registerConsumer 登记一个尾随消费者（安全压缩点的来源）。
func (f *archiveFixture) registerConsumer(t *testing.T, consumer string, cursor uint64) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(),
		`INSERT INTO pgref_tail_cursor (consumer, cursor_pos) VALUES ($1, $2)
		 ON CONFLICT (consumer) DO UPDATE SET cursor_pos = EXCLUDED.cursor_pos`,
		consumer, int64(cursor)); err != nil {
		t.Fatalf("登记尾随游标失败: %v", err)
	}
}

// TestArchiveExportIdempotent 导出幂等：同一批导出两次 ⇒ 归档桶里是同一批
// Key，游标只前进一次，重跑不产生新记录。
func TestArchiveExportIdempotent(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{BatchSize: 10})
	ctx := context.Background()

	f.publish(t, "s1", "r1", "e1")
	f.publish(t, "s1", "r1", "e2")
	f.publish(t, "s1", "r1", "e3")

	n, err := f.arch.ExportEvents(ctx)
	if err != nil {
		t.Fatalf("导出失败: %v", err)
	}
	if n != 3 {
		t.Fatalf("首轮导出应为 3 条，实得 %d", n)
	}
	if f.sink.count() != 3 {
		t.Fatalf("归档桶应有 3 条，实得 %d", f.sink.count())
	}
	firstWrites := f.sink.totalWrites()

	// 重跑：游标已过 ⇒ 没有新数据 ⇒ 不写归档桶。
	n, err = f.arch.ExportEvents(ctx)
	if err != nil {
		t.Fatalf("重跑导出失败: %v", err)
	}
	if n != 0 {
		t.Fatalf("重跑导出应为 0 条，实得 %d", n)
	}
	if f.sink.totalWrites() != firstWrites {
		t.Fatalf("重跑不得再写归档桶（写次数 %d → %d）", firstWrites, f.sink.totalWrites())
	}
	if f.sink.count() != 3 {
		t.Fatalf("归档桶应仍是 3 条（Key 幂等），实得 %d", f.sink.count())
	}
	// 墓碑表：一条一行（重跑不重复）。
	if got := f.countTombstones(t, ArchiveSurfaceEvent); got != 3 {
		t.Fatalf("墓碑应有 3 条，实得 %d", got)
	}
	// 事件行仍在（导出≠删除；删除是清理阶段的事）。
	if got := f.countEvents(t, "s1"); got != 3 {
		t.Fatalf("导出不得删事件行，实得 %d", got)
	}
}

// TestArchiveCleanupKeepsActiveRun 清理不破坏活跃运行：运行未终态 ⇒ 其事件
// 行与任务行一行都不清；终态且超期 ⇒ 才清。
func TestArchiveCleanupKeepsActiveRun(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{BatchSize: 10})
	ctx := context.Background()

	f.seedRun(t, "r-active", "running")
	f.seedRun(t, "r-done", "succeeded")
	f.publish(t, "s-active", "r-active", "e1")
	f.publish(t, "s-done", "r-done", "e1")
	f.registerConsumer(t, "consumer-1", 100)

	stats, err := f.arch.Run(ctx)
	if err != nil {
		t.Fatalf("归档一轮失败: %v", err)
	}
	if stats.Cleaned[ArchiveSurfaceEvent] != 1 {
		t.Fatalf("只应清终态会话的 1 条事件，实得 %d", stats.Cleaned[ArchiveSurfaceEvent])
	}
	if got := f.countEvents(t, "s-active"); got != 1 {
		t.Fatalf("活跃运行的事件行不得被清，实得 %d", got)
	}
	if got := f.countEvents(t, "s-done"); got != 0 {
		t.Fatalf("终态会话的事件行应被清，实得 %d", got)
	}
	// 对账可回查：清掉的行在墓碑里留有内容。
	if got := f.countTombstones(t, ArchiveSurfaceEvent); got != 2 {
		t.Fatalf("墓碑应有 2 条（导出时落一条、清理时落一条），实得 %d", got)
	}
	rows, err := f.pool.Query(ctx,
		`SELECT payload FROM pgref_archive_tombstone WHERE surface = $1`, string(ArchiveSurfaceEvent))
	if err != nil {
		t.Fatalf("读墓碑失败: %v", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var p []byte
		if err := rows.Scan(&p); err != nil {
			t.Fatalf("解析墓碑失败: %v", err)
		}
		if len(p) > 0 {
			found = true
		}
	}
	if !found {
		t.Fatalf("墓碑里必须有内容（对账可回查）")
	}
}

// TestArchiveRerunNoDuplicate 重跑整轮：不重复删、不重复写墓碑。
func TestArchiveRerunNoDuplicate(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{BatchSize: 10})
	ctx := context.Background()

	f.seedRun(t, "r1", "succeeded")
	f.publish(t, "s1", "r1", "e1")
	f.publish(t, "s1", "r1", "e2")
	f.registerConsumer(t, "consumer-1", 100)

	if _, err := f.arch.Run(ctx); err != nil {
		t.Fatalf("首轮归档失败: %v", err)
	}
	tombs := f.countTombstones(t, ArchiveSurfaceEvent)
	writes := f.sink.totalWrites()
	events := f.countEvents(t, "s1")

	if _, err := f.arch.Run(ctx); err != nil {
		t.Fatalf("重跑归档失败: %v", err)
	}
	if got := f.countTombstones(t, ArchiveSurfaceEvent); got != tombs {
		t.Fatalf("重跑不得新增墓碑（%d → %d）", tombs, got)
	}
	if got := f.sink.totalWrites(); got != writes {
		t.Fatalf("重跑不得再写归档桶（%d → %d）", writes, got)
	}
	if got := f.countEvents(t, "s1"); got != events {
		t.Fatalf("重跑不得再删事件行（%d → %d）", events, got)
	}
}

// TestArchiveTaskRowsCleanup 任务行清理：终态 + 已过保留期 + 所属运行终态
// ⇒ 可清；活跃运行 ⇒ 不清；保留期未到 ⇒ 不清。
func TestArchiveTaskRowsCleanup(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{TaskRetention: time.Hour, BatchSize: 10})
	ctx := context.Background()

	f.seedRun(t, "r-done", "succeeded")
	f.seedRun(t, "r-active", "running")
	// 三个终态任务：老 + 运行终态 / 老 + 运行活跃 / 新 + 运行终态。
	if _, err := f.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id,title,deps,state,seq,run_id,updated_at) VALUES
		   ('t-old-done','t','{}','done',1,'r-done',clock_timestamp() - interval '2 days'),
		   ('t-old-active','t','{}','done',1,'r-active',clock_timestamp() - interval '2 days'),
		   ('t-new-done','t','{}','done',1,'r-done',clock_timestamp())`); err != nil {
		t.Fatalf("铺任务行失败: %v", err)
	}
	f.registerConsumer(t, "consumer-1", 100)

	if _, err := f.arch.Run(ctx); err != nil {
		t.Fatalf("归档一轮失败: %v", err)
	}
	var left []string
	rows, err := f.pool.Query(ctx, `SELECT id FROM pgref_board_task ORDER BY id`)
	if err != nil {
		t.Fatalf("读任务行失败: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("解析任务行失败: %v", err)
		}
		left = append(left, id)
	}
	if len(left) != 2 {
		t.Fatalf("只应留下 2 行（活跃运行的 + 保留期未到的），实得 %v", left)
	}
	for _, id := range left {
		if id == "t-old-done" {
			t.Fatalf("终态 + 超期 + 运行终态的任务行应被清，实得 %v", left)
		}
	}
}

// releaserRecorder 读面降级钩子替身（记录被释放的会话）。
type releaserRecorder struct {
	mu       sync.Mutex
	released []string
}

func (r *releaserRecorder) ReleaseSession(_ context.Context, sessionID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, sessionID)
	return nil
}

func (r *releaserRecorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.released))
	copy(out, r.released)
	return out
}

// TestArchiveDegradesReadFace 归档后读面降级（不假成功）：会话的事件被归档
// ⇒ 宿主被通知释放该会话的读面；读面**不假装**会话还在。
func TestArchiveDegradesReadFace(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{BatchSize: 10})
	ctx := context.Background()

	// 真实读面：trace.Collector（内存投影）。
	collector := trace.NewCollector()
	rec := &releaserRecorder{}
	f.arch.WithSessionReleaser(sessionReleaserFunc(func(_ context.Context, sessionID string) error {
		if err := rec.ReleaseSession(ctx, sessionID); err != nil {
			return err
		}
		collector.Reset(sessionID)
		return nil
	}))

	f.seedRun(t, "r1", "succeeded")
	f.publish(t, "s1", "r1", "e1")
	// 读面先有一份投影。
	collector.Handle(eventbus.Event{SessionID: "s1", Type: "e1", OccurredAt: time.Now()})
	if _, ok := collector.Session("s1"); !ok {
		t.Fatalf("归档前读面应有该会话的投影")
	}
	f.registerConsumer(t, "consumer-1", 100)

	stats, err := f.arch.Run(ctx)
	if err != nil {
		t.Fatalf("归档一轮失败: %v", err)
	}
	if len(stats.Released) != 1 || stats.Released[0] != "s1" {
		t.Fatalf("会话归档后应被降级（释放），实得 %v", stats.Released)
	}
	if got := rec.list(); len(got) != 1 || got[0] != "s1" {
		t.Fatalf("降级钩子应被调用一次（s1），实得 %v", got)
	}
	// 不假成功：读面不再端着一份「看起来还在跑」的旧视图。
	if _, ok := collector.Session("s1"); ok {
		t.Fatalf("归档后的读面不得继续假装该会话还在")
	}
}

// sessionReleaserFunc 函数形态的降级钩子（便于装配）。
type sessionReleaserFunc func(ctx context.Context, sessionID string) error

func (f sessionReleaserFunc) ReleaseSession(ctx context.Context, sessionID string) error {
	return f(ctx, sessionID)
}

// TestArchiveFailClosedWithoutJudge 缺判定面 ⇒ 拒判（报错），一行都不清。
func TestArchiveFailClosedWithoutJudge(t *testing.T) {
	dsn := requireDSN(t)
	pool := archivePool(t, dsn)
	ctx := context.Background()
	arch := NewArchiver(pool, newMemSink(), ArchivePolicy{BatchSize: 10})
	if _, err := arch.Run(ctx); err == nil {
		t.Fatalf("未装配终态判定面时必须报错（不猜），实得 nil")
	}
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_event`).Scan(&n); err != nil {
		t.Fatalf("数事件行失败: %v", err)
	}
	if n != 0 {
		t.Fatalf("未装配判定面时不得删任何行，实得 %d", n)
	}
}

// TestArchiveWithoutCompactGuardKeepsEvents 缺安全压缩点 ⇒ 事件行一行都不清
// （fail-closed：宁可留，不可静默丢帧）。
func TestArchiveWithoutCompactGuardKeepsEvents(t *testing.T) {
	dsn := requireDSN(t)
	pool := archivePool(t, dsn)
	ctx := context.Background()
	events := NewEventStore(pool)
	arch := NewArchiver(pool, newMemSink(), ArchivePolicy{BatchSize: 10}).
		WithJudge(NewPGStatusJudge(pool, []string{"succeeded"}))
	if _, err := events.Insert(ctx, eventbus.Event{
		SessionID: "s1", Type: "e1", Payload: map[string]any{"run_id": "r1"},
	}); err != nil {
		t.Fatalf("发布事件失败: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO pgref_run (id, status, gen) VALUES ('r1','succeeded',1)`); err != nil {
		t.Fatalf("写运行记录失败: %v", err)
	}
	stats, err := arch.Run(ctx)
	if err != nil {
		t.Fatalf("归档一轮失败: %v", err)
	}
	if stats.Cleaned[ArchiveSurfaceEvent] != 0 {
		t.Fatalf("没有安全压缩点时事件行一行都不清，实得 %d", stats.Cleaned[ArchiveSurfaceEvent])
	}
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_event`).Scan(&n); err != nil {
		t.Fatalf("数事件行失败: %v", err)
	}
	if n != 1 {
		t.Fatalf("事件行应仍在（未清），实得 %d", n)
	}
}

// TestArchiveNotEnabledByDefault 默认不开启：未装配归档出口 ⇒ 没有任何行被
// 删（表状态逐字不变）。
func TestArchiveNotEnabledByDefault(t *testing.T) {
	dsn := requireDSN(t)
	pool := archivePool(t, dsn)
	ctx := context.Background()
	events := NewEventStore(pool)
	board := NewBoardStore(pool)
	if _, err := events.Insert(ctx, eventbus.Event{SessionID: "s1", Type: "e1"}); err != nil {
		t.Fatalf("发布事件失败: %v", err)
	}
	board.Seed(taskboard.Task{ID: "t1", State: taskboard.StateOpen})
	if _, err := pool.Exec(ctx,
		`INSERT INTO pgref_run (id, status, gen) VALUES ('r1','succeeded',1)`); err != nil {
		t.Fatalf("写运行记录失败: %v", err)
	}

	// 宿主没有装配归档出口 ⇒ 什么都不做（只跑读面）。
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_event`).Scan(&n); err != nil {
		t.Fatalf("数事件行失败: %v", err)
	}
	if n != 1 {
		t.Fatalf("未装配时事件行应仍在，实得 %d", n)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_board_task`).Scan(&n); err != nil {
		t.Fatalf("数任务行失败: %v", err)
	}
	if n != 1 {
		t.Fatalf("未装配时任务行应仍在，实得 %d", n)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_archive_tombstone`).Scan(&n); err != nil {
		t.Fatalf("数墓碑失败: %v", err)
	}
	if n != 0 {
		t.Fatalf("未装配时不得有墓碑，实得 %d", n)
	}
	// 装配后才有副作用（同一套数据现在会被归档）。
	arch := NewArchiver(pool, newMemSink(), ArchivePolicy{BatchSize: 10}).
		WithJudge(NewPGStatusJudge(pool, []string{"succeeded"})).
		WithCompactGuard(NewPGCompactGuard(pool))
	if _, err := pool.Exec(ctx,
		`INSERT INTO pgref_tail_cursor (consumer, cursor_pos) VALUES ('c1', 100)`); err != nil {
		t.Fatalf("登记尾随游标失败: %v", err)
	}
	if _, err := arch.Run(ctx); err != nil {
		t.Fatalf("装配后归档失败: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgref_archive_tombstone`).Scan(&n); err != nil {
		t.Fatalf("数墓碑失败: %v", err)
	}
	if n == 0 {
		t.Fatalf("装配后应有墓碑")
	}
}

// TestArchiveCleanupBlockedHeadDoesNotStall 队头一批暂时清不了的行不得把其后
// 已超期的行永久挡住（runtime#260）：三个面的队头都占满整批（BatchSize=2，
// 全是活跃运行的行），终态 + 已超期的行排在它们之后 ⇒ 有限轮内必须被清掉。
func TestArchiveCleanupBlockedHeadDoesNotStall(t *testing.T) {
	dsn := requireDSN(t)
	f := newArchiveFixture(t, dsn, ArchivePolicy{BatchSize: 2})
	ctx := context.Background()

	f.seedRun(t, "r-act-1", "running")
	f.seedRun(t, "r-act-2", "running")
	f.seedRun(t, "r-done", "succeeded")

	// 事件面：队头两条活跃会话事件占满整批，终态会话的事件排在其后。
	f.publish(t, "s-act", "r-act-1", "e1")
	f.publish(t, "s-act", "r-act-1", "e2")
	f.publish(t, "s-done", "r-done", "e1")

	// 快照面：run_id 字典序队头是活跃运行的快照，终态运行排在后面。
	if _, err := f.pool.Exec(ctx,
		`INSERT INTO pgref_snapshot (run_id, seq, status, done, fields, updated_at) VALUES
		   ('r-act-1', 1, 'running', '{}', '', now() - interval '2 days'),
		   ('r-act-2', 1, 'running', '{}', '', now() - interval '2 days'),
		   ('r-done', 1, 'succeeded', '{}', '', now() - interval '2 days')`); err != nil {
		t.Fatalf("铺快照行失败: %v", err)
	}

	// 任务面：队头两个 done 任务属于活跃运行，终态运行的任务排在其后。
	if _, err := f.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id, title, deps, state, seq, run_id, updated_at) VALUES
		   ('a-task-1', 't', '{}', 'done', 1, 'r-act-1', now() - interval '2 days'),
		   ('a-task-2', 't', '{}', 'done', 1, 'r-act-2', now() - interval '2 days'),
		   ('z-task', 't', '{}', 'done', 1, 'r-done', now() - interval '2 days')`); err != nil {
		t.Fatalf("铺任务行失败: %v", err)
	}
	f.registerConsumer(t, "consumer-1", 100)

	for round := 1; round <= 5; round++ {
		if _, err := f.arch.Run(ctx); err != nil {
			t.Fatalf("归档第 %d 轮失败: %v", round, err)
		}
	}

	if got := f.countEvents(t, "s-done"); got != 0 {
		t.Fatalf("队头活跃行挡住了其后超期行：终态会话事件应被清，实得 %d", got)
	}
	if got := f.countEvents(t, "s-act"); got != 2 {
		t.Fatalf("活跃运行的事件行不得被清，实得 %d", got)
	}
	var remainSnapshots []string
	rows, err := f.pool.Query(ctx, `SELECT run_id FROM pgref_snapshot ORDER BY run_id`)
	if err != nil {
		t.Fatalf("读快照行失败: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("解析快照行失败: %v", err)
		}
		remainSnapshots = append(remainSnapshots, id)
	}
	if len(remainSnapshots) != 2 || remainSnapshots[0] != "r-act-1" || remainSnapshots[1] != "r-act-2" {
		t.Fatalf("只应留下活跃运行的快照（r-act-1 / r-act-2），实得 %v", remainSnapshots)
	}
	var remainTasks []string
	trows, err := f.pool.Query(ctx, `SELECT id FROM pgref_board_task ORDER BY id`)
	if err != nil {
		t.Fatalf("读任务行失败: %v", err)
	}
	defer trows.Close()
	for trows.Next() {
		var id string
		if err := trows.Scan(&id); err != nil {
			t.Fatalf("解析任务行失败: %v", err)
		}
		remainTasks = append(remainTasks, id)
	}
	if len(remainTasks) != 2 || remainTasks[0] != "a-task-1" || remainTasks[1] != "a-task-2" {
		t.Fatalf("只应留下活跃运行的任务行（a-task-1 / a-task-2），实得 %v", remainTasks)
	}
}
