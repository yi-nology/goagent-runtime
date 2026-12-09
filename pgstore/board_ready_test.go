package pgstore

// board_ready_test.go —— taskboard.ReadyBoard.ClaimReady 的 PG 判据
// （runtime#173）。真实 PostgreSQL；无 GAK_PGREF_DSN 显式 skip 写明起法，
// 不伪造结果。
//
// 判据覆盖（对照 issue #173 验收标准）：
//   - 契约基本面：至多 n、令牌/代次铸造、不足不报错、n<=0 拒；
//   - 状态白名单 ⇔ kernel 词表逐态钉住（SQL 字面量与 State.Claimable 对齐）；
//   - 依赖未完成 / 依赖缺失不进候选；
//   - not_before / priority 调度维度（零值 = 旧行为逐字不变）；
//   - 双副本并发：同一任务至多一个赢家，输家拿到空结果不是错误；
//   - 过期接管：过期 claimed 进就绪集，旧持有者迟到 Complete/Renew 被
//     ErrLeaseLost 拒（资格在到期时刻终止，kernel issue #497 口径）；
//   - 空转副本不再全表扫：EXPLAIN 佐证（就绪索引被真的选中）。

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/taskboard"
)

// TestPGClaimReadyBasics 契约基本面：至多 n / 不足不报错 / n<=0 拒 / 令牌
// 由存储铸造。
func TestPGClaimReadyBasics(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	for _, id := range []taskboard.TaskID{"ready-1", "ready-2", "ready-3"} {
		if err := board.Submit(ctx, taskboard.Task{ID: id, Title: "任务 " + string(id)}); err != nil {
			t.Fatalf("Submit %s: %v", id, err)
		}
	}

	got, err := board.ClaimReady(ctx, "agent-a", 2, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("ClaimReady: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("应领到 2 个，实际 %d", len(got))
	}
	seen := map[taskboard.TaskID]bool{}
	for _, tk := range got {
		if seen[tk.ID] {
			t.Fatalf("同一批任务 id 重复: %s", tk.ID)
		}
		seen[tk.ID] = true
		if tk.State != taskboard.StateClaimed || tk.Owner != "agent-a" {
			t.Fatalf("认领结果态不对: %+v", tk)
		}
		if tk.Lease.Token == "" {
			t.Fatalf("令牌应由存储铸造: %+v", tk)
		}
	}

	// 只剩 1 个就绪：要 2 个返回实际领到的，不报错。
	got2, err := board.ClaimReady(ctx, "agent-b", 2, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got2) != 1 {
		t.Fatalf("不足 n 应返回实际数: n=%d err=%v", len(got2), err)
	}

	// 领空是正常结论：再要一个应该是 0 个 + nil 错误。
	got3, err := board.ClaimReady(ctx, "agent-a", 1, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got3) != 0 {
		t.Fatalf("就绪耗尽应领空不报错: got=%d err=%v", len(got3), err)
	}

	// 非法批量显式拒绝。
	if _, err := board.ClaimReady(ctx, "agent-a", 0, taskboard.ClaimRequest{}); !errors.Is(err, taskboard.ErrInvalidBatch) {
		t.Fatalf("n=0 应报 ErrInvalidBatch: %v", err)
	}
	if _, err := board.ClaimReady(ctx, "agent-a", -1, taskboard.ClaimRequest{}); !errors.Is(err, taskboard.ErrInvalidBatch) {
		t.Fatalf("n<0 应报 ErrInvalidBatch: %v", err)
	}
}

// TestPGClaimReadyStateWhitelist SQL 状态白名单 ⇔ kernel 词表逐态对齐：
// 词表里的每个状态各摆一行（AllStates 出口逐态驱动），ClaimReady 只领
// open / failed / 过期 claimed。多领与漏领都会红——白名单字面量与
// State.Claimable 的对齐由此钉住，不靠注释承诺。
func TestPGClaimReadyStateWhitelist(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	now := time.Now()
	board.UseClock(func() time.Time { return now })

	// 词表四态逐一入表（Submit 只收 open；failed/done 直接落库构造——
	// 它们是认领面在用的状态，投递面不该收）。
	if err := board.Submit(ctx, taskboard.Task{ID: "wl-open"}); err != nil {
		t.Fatalf("Seed open: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "wl-claimed-live"}); err != nil {
		t.Fatalf("Seed claimed-live: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "wl-claimed-exp"}); err != nil {
		t.Fatalf("Seed claimed-exp: %v", err)
	}
	if _, err := board.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id, state, seq) VALUES ('wl-failed', 'failed', 1), ('wl-done', 'done', 1)
		 ON CONFLICT (id) DO NOTHING`); err != nil {
		t.Fatalf("Seed failed/done: %v", err)
	}
	live, err := board.Claim(ctx, "wl-claimed-live", "agent-a", taskboard.ClaimRequest{TTL: 24 * time.Hour})
	if err != nil {
		t.Fatalf("Claim live: %v", err)
	}
	exp, err := board.Claim(ctx, "wl-claimed-exp", "agent-a", taskboard.ClaimRequest{TTL: time.Hour})
	if err != nil {
		t.Fatalf("Claim exp: %v", err)
	}
	now = now.Add(2 * time.Hour) // wl-claimed-exp 过期，wl-claimed-live 仍活

	got, err := board.ClaimReady(ctx, "agent-zz", 10, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("ClaimReady: %v", err)
	}
	ids := map[taskboard.TaskID]bool{}
	for _, tk := range got {
		ids[tk.ID] = true
	}
	wantReady := map[taskboard.TaskID]bool{
		"wl-open":        true,
		"wl-failed":      true,
		"wl-claimed-exp": true, // 接管语义
	}
	for id := range wantReady {
		if !ids[id] {
			t.Fatalf("就绪任务 %s 应被领到", id)
		}
	}
	for _, id := range []taskboard.TaskID{"wl-claimed-live", "wl-done"} {
		if ids[id] {
			t.Fatalf("非就绪任务 %s 不应被领（多领即白名单失真）", id)
		}
	}
	if len(got) != len(wantReady) {
		t.Fatalf("领到的集合应恰为就绪集: got=%v", ids)
	}
	for _, tk := range got {
		if tk.ID == "wl-claimed-exp" && tk.Lease.Fence <= exp.Lease.Fence {
			t.Fatalf("接管代次应递增: %d → %d", exp.Lease.Fence, tk.Lease.Fence)
		}
	}
	_ = live
	// 词表全集确实只有这四态（若内核新增状态，此断言当天即红——提醒把
	// SQL 白名单一起改）。
	if got := taskboard.AllStates(); len(got) != 4 {
		t.Fatalf("kernel 任务状态词表变了（%v）：SQL 白名单与判据必须同步修订", got)
	}
}

// TestPGClaimReadyDeps 依赖判据：依赖未完成 / 依赖缺失不进候选；全部 done
// 才可领。NOT EXISTS 翻译与 depsDone（单条 Claim 同款判据）同口径。
func TestPGClaimReadyDeps(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	mustSubmit := func(id string, deps ...string) {
		t.Helper()
		ds := make([]taskboard.TaskID, len(deps))
		for i, d := range deps {
			ds[i] = taskboard.TaskID(d)
		}
		if err := board.Submit(ctx, taskboard.Task{ID: taskboard.TaskID(id), Deps: ds}); err != nil {
			t.Fatalf("Submit %s: %v", id, err)
		}
	}

	mustSubmit("dep-done")                       // 走完 open → claimed → done
	mustSubmit("dep-open")                       // 未完成
	mustSubmit("blocked-missing", "dep-missing") // 依赖不存在 = 未完成
	mustSubmit("blocked-open", "dep-open")       // 依赖未完成
	mustSubmit("ready-ok", "dep-done")           // 依赖已解
	// dep-done 真正落到终态（否则 ready-ok 的依赖判不通过）。
	doneT, err := board.Claim(ctx, "dep-done", "agent-a", taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("Claim dep-done: %v", err)
	}
	if err := board.Complete(ctx, "dep-done", doneT.Lease.Token); err != nil {
		t.Fatalf("Complete dep-done: %v", err)
	}

	got, err := board.ClaimReady(ctx, "agent-a", 10, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("ClaimReady: %v", err)
	}
	ids := map[taskboard.TaskID]bool{}
	for _, tk := range got {
		ids[tk.ID] = true
	}
	if !ids["ready-ok"] || !ids["dep-open"] {
		t.Fatalf("无依赖与已解依赖的任务应可领: %v", ids)
	}
	if ids["dep-done"] {
		t.Fatal("终态任务不应被领")
	}
	if ids["blocked-missing"] {
		t.Fatal("依赖缺失的任务不应被领（不存在 = 未完成）")
	}
	if ids["blocked-open"] {
		t.Fatal("依赖未完成的任务不应被领")
	}
}

// TestPGClaimReadySchedule 调度维度：not_before 未到不领、到了可领；
// priority 高者先出队；零值 = 按 id 序（旧行为逐字不变）。
func TestPGClaimReadySchedule(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	now := time.Now()
	board.UseClock(func() time.Time { return now })

	if err := board.SubmitScheduled(ctx, taskboard.Task{ID: "sc-future"}, Schedule{NotBefore: now.Add(time.Hour)}); err != nil {
		t.Fatalf("SubmitScheduled future: %v", err)
	}
	if err := board.SubmitScheduled(ctx, taskboard.Task{ID: "sc-past"}, Schedule{NotBefore: now.Add(-time.Minute)}); err != nil {
		t.Fatalf("SubmitScheduled past: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "sc-zero"}); err != nil {
		t.Fatalf("Submit zero: %v", err)
	}

	got, err := board.ClaimReady(ctx, "agent-a", 10, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil {
		t.Fatalf("ClaimReady: %v", err)
	}
	ids := map[taskboard.TaskID]bool{}
	for _, tk := range got {
		ids[tk.ID] = true
	}
	if ids["sc-future"] {
		t.Fatal("not_before 未到的任务不应被领")
	}
	if !ids["sc-past"] || !ids["sc-zero"] {
		t.Fatalf("已到时刻与无约束的任务应可领: %v", ids)
	}

	// priority 高者先出队（同批领满时顺序确定）。
	_, _, board2, _ := freshStores(t, dsn)
	for i := 0; i < 4; i++ {
		id := taskboard.TaskID(fmt.Sprintf("pri-%02d", i))
		pri := int32(i % 3) // 0,1,2,0
		if err := board2.SubmitScheduled(ctx, taskboard.Task{ID: id}, Schedule{Priority: pri}); err != nil {
			t.Fatalf("SubmitScheduled %s: %v", id, err)
		}
	}
	got2, err := board2.ClaimReady(ctx, "agent-a", 2, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got2) != 2 {
		t.Fatalf("ClaimReady 2: got=%d err=%v", len(got2), err)
	}
	if got2[0].ID != "pri-02" || got2[1].ID != "pri-01" {
		t.Fatalf("priority 应决定出队序: %s, %s", got2[0].ID, got2[1].ID)
	}

	// 全零优先级：按 id 序（与旧 List+Claim 路径的候选序一致 ⇒ 零回归）。
	_, _, board3, _ := freshStores(t, dsn)
	for _, id := range []string{"zero-b", "zero-a", "zero-c"} {
		if err := board3.Submit(ctx, taskboard.Task{ID: taskboard.TaskID(id)}); err != nil {
			t.Fatalf("Submit %s: %v", id, err)
		}
	}
	got3, err := board3.ClaimReady(ctx, "agent-a", 3, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got3) != 3 {
		t.Fatalf("ClaimReady 3: got=%d err=%v", len(got3), err)
	}
	if got3[0].ID != "zero-a" || got3[1].ID != "zero-b" || got3[2].ID != "zero-c" {
		t.Fatalf("全零优先级应按 id 序: %s,%s,%s", got3[0].ID, got3[1].ID, got3[2].ID)
	}
}

// TestPGClaimReadyConcurrentSingleWinner 双副本并发：同一任务至多一个赢家；
// 输家拿到「本轮没轮上」的空结果，不是错误（kernel ready.go 契约）。
func TestPGClaimReadyConcurrentSingleWinner(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	if err := board.Submit(ctx, taskboard.Task{ID: "race-1"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	const contenders = 8
	type outcome struct {
		n int
	}
	results := make(chan outcome, contenders)
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			agent := taskboard.AgentID(fmt.Sprintf("agent-%d", i))
			got, err := board.ClaimReady(ctx, agent, 1, taskboard.ClaimRequest{TTL: time.Minute})
			if err != nil {
				t.Errorf("副本 %s ClaimReady 报错（契约：竞争失败不是错误）: %v", agent, err)
				return
			}
			results <- outcome{n: len(got)}
		}(i)
	}
	wg.Wait()
	close(results)

	winners := 0
	for r := range results {
		if r.n > 0 {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("同一任务至多一个赢家，实际 %d 个", winners)
	}
}

// TestPGClaimReadyTakeover 过期接管：过期 claimed 进就绪集被别人领走；
// 旧持有者迟到的 Complete / Renew 被拒（ErrLeaseLost——资格在到期时刻
// 终止，kernel issue #497 口径）；接管者的令牌/代次是新铸的。
func TestPGClaimReadyTakeover(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	now := time.Now()
	board.UseClock(func() time.Time { return now })

	if err := board.Submit(ctx, taskboard.Task{ID: "take-1"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	first, err := board.Claim(ctx, "take-1", "agent-a", taskboard.ClaimRequest{TTL: time.Hour})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	// 活持有期内不进就绪集。
	got, err := board.ClaimReady(ctx, "agent-b", 5, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got) != 0 {
		t.Fatalf("活持有期不应被批量领取: got=%d err=%v", len(got), err)
	}

	now = now.Add(2 * time.Hour) // 持有者「崩溃」：租约过期
	got, err = board.ClaimReady(ctx, "agent-b", 5, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got) != 1 {
		t.Fatalf("过期后应被接管: got=%d err=%v", len(got), err)
	}
	takeover := got[0]
	if takeover.Lease.Token == first.Lease.Token {
		t.Fatal("接管应铸造新令牌")
	}
	if takeover.Lease.Fence <= first.Lease.Fence {
		t.Fatalf("接管代次应递增: %d → %d", first.Lease.Fence, takeover.Lease.Fence)
	}

	// 旧持有者迟到的收场/续期一律被拒，且不动摇接管者的租约。
	if err := board.Complete(ctx, "take-1", first.Lease.Token); !errors.Is(err, taskboard.ErrLeaseLost) {
		t.Fatalf("过期持有者迟到 Complete 应被拒: %v", err)
	}
	if _, err := board.Renew(ctx, "take-1", first.Lease.Token, taskboard.ClaimRequest{TTL: time.Minute}); !errors.Is(err, taskboard.ErrLeaseLost) {
		t.Fatalf("过期持有者迟到 Renew 应被拒: %v", err)
	}
	if _, err := board.Claim(ctx, "take-1", "agent-c", taskboard.ClaimRequest{TTL: time.Minute}); !errors.Is(err, taskboard.ErrTaken) {
		t.Fatalf("接管者的持有不应被迟到动作动摇: %v", err)
	}
	if err := board.Complete(ctx, "take-1", takeover.Lease.Token); err != nil {
		t.Fatalf("接管者正常收场应成功: %v", err)
	}
}

// TestPGClaimReadyExplainNoSeqScan 空转副本不再全表扫（验收标准 §4.5）：
// 表里有大量非就绪行时，批量领取的查询计划应走就绪/接管索引（对
// pgref_board_task 无 Seq Scan）。这是「就绪索引被真的选中」的机器证据，
// 不是注释承诺。
func TestPGClaimReadyExplainNoSeqScan(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	_, _, board, _ := freshStores(t, dsn)

	const bulk = 20000
	// 大批量非就绪行（done，落在部分索引之外）+ 少量就绪行：若走全表扫，
	// 空转副本每拍的成本随任务总量线性放大——正是本 issue 根治的病灶。
	if _, err := board.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id, state, seq)
		 SELECT 'bulk-'||g, 'done', 1 FROM generate_series(1, $1) g
		 ON CONFLICT (id) DO NOTHING`, bulk); err != nil {
		t.Fatalf("摆非就绪行失败: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "bulk-ready-1"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "bulk-ready-2"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	var now time.Time
	if err := board.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatalf("读库时钟失败: %v", err)
	}
	plan, err := explainClaimReady(ctx, board.pool, 1, now)
	if err != nil {
		t.Fatalf("EXPLAIN 失败: %v", err)
	}
	if planHasSeqScanOnBoardTask(plan) {
		t.Fatalf("批量领取计划走了全表扫（就绪索引未被选中）:\n%s", string(plan))
	}
	// 就绪任务仍能领到（判据与性能互不遮挡）。
	got, err := board.ClaimReady(ctx, "agent-a", 1, taskboard.ClaimRequest{TTL: time.Minute})
	if err != nil || len(got) != 1 {
		t.Fatalf("索引路径应仍领得到: got=%d err=%v", len(got), err)
	}
}

// explainClaimReady 对批量领取 SQL 跑 EXPLAIN (FORMAT JSON)。与 claimReadySQL
// 同一常量拼装——文本漂移会让证据失真。
func explainClaimReady(ctx context.Context, pool *pgxpool.Pool, n int, now time.Time) (json.RawMessage, error) {
	sql := "EXPLAIN (FORMAT JSON, COSTS OFF) " + claimReadySQL
	rows, err := pool.Query(ctx, sql, n, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []byte
	first := true
	for rows.Next() {
		var line []byte
		if err := rows.Scan(&line); err != nil {
			return nil, err
		}
		if !first {
			out = append(out, '\n')
		}
		first = false
		out = append(out, line...)
	}
	return json.RawMessage(out), rows.Err()
}

// planHasSeqScanOnBoardTask 判计划里是否有对 pgref_board_task 的 Seq Scan。
// 计划解析不了 ⇒ 判据跑不起来 ⇒ 判红（不许静默绿）。
func planHasSeqScanOnBoardTask(plan json.RawMessage) bool {
	var doc []struct {
		Plan planNode `json:"Plan"`
	}
	if err := json.Unmarshal(plan, &doc); err != nil || len(doc) == 0 {
		return true
	}
	return scanNode(&doc[0].Plan)
}

type planNode struct {
	NodeType string     `json:"Node Type"`
	Relation string     `json:"Relation Name"`
	Plans    []planNode `json:"Plans"`
}

func scanNode(n *planNode) bool {
	if n.NodeType == "Seq Scan" && n.Relation == "pgref_board_task" {
		return true
	}
	for i := range n.Plans {
		if scanNode(&n.Plans[i]) {
			return true
		}
	}
	return false
}

// BenchmarkPGClaimReady 规模基准（验收标准 §4.6 的数据来源）：固定就绪集、
// 放大表总量，量「空转一拍」的成本随任务总量的曲线。跑法：
//
//	GAK_PGREF_DSN=... go test ./pgstore/ -run '^$' -bench BenchmarkPGClaimReady -benchtime 5x
func BenchmarkPGClaimReady(b *testing.B) {
	dsn := requireDSN(b)
	ctx := context.Background()
	_, _, board, _ := freshStores(b, dsn)

	const bulk = 10000
	if _, err := board.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id, state, seq)
		 SELECT 'bench-'||g, 'done', 1 FROM generate_series(1, $1) g
		 ON CONFLICT (id) DO NOTHING`, bulk); err != nil {
		b.Fatalf("摆基线行失败: %v", err)
	}
	if err := board.Submit(ctx, taskboard.Task{ID: "bench-ready"}); err != nil {
		b.Fatalf("Submit: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// 每轮领走唯一就绪任务后归还，模拟「空转副本每拍扫一遍」的稳态。
		got, err := board.ClaimReady(ctx, "bench-agent", 1, taskboard.ClaimRequest{TTL: time.Minute})
		if err != nil {
			b.Fatalf("ClaimReady: %v", err)
		}
		if len(got) == 1 {
			if err := board.Release(ctx, got[0].ID, got[0].Lease.Token); err != nil {
				b.Fatalf("Release: %v", err)
			}
		}
	}
}

// BenchmarkPGBoardList 对照组：旧路径「每拍全量 List」在同一张 1 万行表上的
// 成本——与 BenchmarkPGClaimReady 相除即「根治前后」的量级对比。
func BenchmarkPGBoardList(b *testing.B) {
	dsn := requireDSN(b)
	ctx := context.Background()
	_, _, board, _ := freshStores(b, dsn)

	const bulk = 10000
	if _, err := board.pool.Exec(ctx,
		`INSERT INTO pgref_board_task (id, state, seq)
		 SELECT 'bench-list-'||g, 'done', 1 FROM generate_series(1, $1) g
		 ON CONFLICT (id) DO NOTHING`, bulk); err != nil {
		b.Fatalf("摆基线行失败: %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tasks, err := board.List(ctx)
		if err != nil {
			b.Fatalf("List: %v", err)
		}
		if len(tasks) == 0 {
			b.Fatal("List 应读到底层行")
		}
	}
}
