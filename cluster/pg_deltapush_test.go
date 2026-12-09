package cluster_test

// pg_deltapush_test.go —— 增量推送参考传输的真 PG 判据（runtime#178）。
// 无 GAK_PGREF_DSN 显式 skip 写明起法，不伪造结果。
//
// 对照 issue §4「断线 → 降级补读 → 重连 → 先补后推，事件不丢不重
//（（sessionID, seq）断言）」。

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pgstore"
)

// deltaRequireDSN 环境门（与 pg_cluster_test 的 requireDSN 同一口径，
// 本文件自带一份避免跨文件耦合：无库显式 skip 写明起法）。
func deltaRequireDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("GAK_PGREF_DSN")
	if dsn == "" {
		t.Skipf("GAK_PGREF_DSN 未设置：增量推送判据需要真实 PostgreSQL（不伪造结果）。" +
			"起法：make integration 或 GAK_PGREF_DSN=... go test ./cluster/ -run TestPGDeltaPush")
	}
	return dsn
}

func deltaTestSchema(t *testing.T, dsn string) string {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("连接失败: %v", err)
	}
	defer pool.Close()
	schema := fmt.Sprintf("gak_dpush_%d", time.Now().UnixNano())
	if _, err := pool.Exec(context.Background(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("建 schema 失败: %v", err)
	}
	t.Cleanup(func() {
		p2, e2 := pgxpool.New(context.Background(), dsn)
		if e2 == nil {
			defer p2.Close()
			_, _ = p2.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		}
	})
	return schema
}

// TestPGDeltaPushLosslessResume 断线 → 降级补读 → 重连先补后推：消费方
// 收到的片段集 = 生产片段集（无丢失、无重复——（sessionID, 事件 id）断言）。
func TestPGDeltaPushLosslessResume(t *testing.T) {
	dsn := deltaRequireDSN(t)
	ctx := context.Background()
	store := mustStoreForBridge(t, dsn)
	bridge, err := cluster.NewDeltaBridge(store.Events())
	if err != nil {
		t.Fatalf("装配桥接: %v", err)
	}

	const session = "push-sess-1"
	// 第一波 3 片（连接前就有——「补」的部分）。
	for i := 0; i < 3; i++ {
		bridge.Sink(ctx, session, map[string]any{"seq": float64(i), "text": fmt.Sprintf("d-%d", i)})
	}

	srv, err := cluster.NewDeltaStreamServer(bridge)
	if err != nil {
		t.Fatalf("装配推送端点: %v", err)
	}
	hs := httptest.NewServer(srv)
	defer hs.Close()

	// 消费方：收片段（去重后），游标持久化进内存替身。
	var (
		mu     sync.Mutex
		got    []string
		cursor uint64
	)
	saveCursor := func(_ context.Context, cur uint64) error {
		mu.Lock()
		cursor = cur
		mu.Unlock()
		return nil
	}
	onDelta := func(_ context.Context, sid string, payload map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, fmt.Sprintf("%v", payload["text"]))
		return nil
	}
	client, err := cluster.NewDeltaStreamClient(hs.URL, session, 0, saveCursor, onDelta)
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(runCtx) }()

	// 第二波 3 片（连接建立后的「推」的部分）。
	time.Sleep(500 * time.Millisecond)
	for i := 3; i < 6; i++ {
		bridge.Sink(ctx, session, map[string]any{"seq": float64(i), "text": fmt.Sprintf("d-%d", i)})
	}

	// 等全部 6 片被消费（确定性等待：轮询断言收齐即返回）。
	// 锁纪律：读 got/cursor 都在临界区内快照，Fatal 一律在锁外
	//（Fatal = Goexit，锁内退出会把互斥锁留给死人——本用例第一版真踩过）。
	deadline := time.Now().Add(6 * time.Second)
	var snapshot []string
	for {
		mu.Lock()
		snapshot = append([]string(nil), got...)
		cur := cursor
		mu.Unlock()
		if len(snapshot) >= 6 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			_ = <-runDone
			t.Fatalf("6s 内未收齐片段: got=%v cursor=%d", snapshot, cur)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	_ = <-runDone

	// 不丢不重：恰好 d-0..d-5 各一次，且按序（补读在前、推流续序）。
	want := []string{"d-0", "d-1", "d-2", "d-3", "d-4", "d-5"}
	if len(snapshot) != len(want) {
		t.Fatalf("片段数不对（重复或丢失）: got=%v", snapshot)
	}
	for i, w := range want {
		if snapshot[i] != w {
			t.Fatalf("片段序不对（先补后推应有界）: got=%v", snapshot)
		}
	}
	mu.Lock()
	cur := cursor
	mu.Unlock()
	if cur == 0 {
		t.Fatal("游标应已确认推进")
	}
}

// TestPGDeltaPushConfirmFailNoDupNoLoss 游标确认单次故障：aborts ⇒ 重连 ⇒
// 重放窗口**不丢片**（游标语义 = 最后已见 id；写成 id+1 会跳过 id=cursor
// 那片——本用例对「静默丢片」变异红）也**不重投**（已送达的不因重连重复）。
func TestPGDeltaPushConfirmFailNoDupNoLoss(t *testing.T) {
	dsn := deltaRequireDSN(t)
	ctx := context.Background()
	store := mustStoreForBridge(t, dsn)
	bridge, err := cluster.NewDeltaBridge(store.Events())
	if err != nil {
		t.Fatalf("装配桥接: %v", err)
	}
	const session = "push-sess-3"
	for i := 0; i < 4; i++ {
		bridge.Sink(ctx, session, map[string]any{"seq": float64(i), "text": fmt.Sprintf("r-%d", i)})
	}

	srv, err := cluster.NewDeltaStreamServer(bridge)
	if err != nil {
		t.Fatalf("装配推送端点: %v", err)
	}
	hs := httptest.NewServer(srv)
	defer hs.Close()

	var (
		mu        sync.Mutex
		got       []string
		cursor    uint64
		saveFails int
	)
	saveCursor := func(_ context.Context, cur uint64) error {
		mu.Lock()
		defer mu.Unlock()
		if saveFails == 0 && cur >= 3 {
			// 单次注入：id=3 那片的确认失败（游标停在 2 = 最后已见）。
			saveFails++
			return fmt.Errorf("simulated cursor store outage")
		}
		cursor = cur
		return nil
	}
	onDelta := func(_ context.Context, _ string, payload map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, fmt.Sprintf("%v", payload["text"]))
		return nil
	}
	client, err := cluster.NewDeltaStreamClient(hs.URL, session, 0, saveCursor, onDelta)
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(runCtx) }()

	deadline := time.Now().Add(8 * time.Second)
	var snapshot []string
	for {
		mu.Lock()
		snapshot = append([]string(nil), got...)
		savedFails := saveFails
		cur := cursor
		mu.Unlock()
		if len(snapshot) >= 4 && savedFails == 1 && cur >= 4 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			_ = <-runDone
			t.Fatalf("确认失败后未收敛: got=%v cursor=%d saveFails=%d", snapshot, cur, savedFails)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	_ = <-runDone

	want := []string{"r-0", "r-1", "r-2", "r-3"}
	if len(snapshot) != len(want) {
		t.Fatalf("确认失败后应不丢不重: got=%v", snapshot)
	}
	for i, w := range want {
		if snapshot[i] != w {
			t.Fatalf("片段序不对: got=%v", snapshot)
		}
	}
}

// TestPGDeltaPushRedeliveryAfterConsumeError 消费回调单次失败：重连重放必须
// 把**未送达**的那片再投一次（去重标记在失败时撤销）——否则消费失败的那片
// 被去重吞掉（丢失的另一种形态）。成功送达集仍恰一次。
func TestPGDeltaPushRedeliveryAfterConsumeError(t *testing.T) {
	dsn := deltaRequireDSN(t)
	ctx := context.Background()
	store := mustStoreForBridge(t, dsn)
	bridge, err := cluster.NewDeltaBridge(store.Events())
	if err != nil {
		t.Fatalf("装配桥接: %v", err)
	}
	const session = "push-sess-4"
	for i := 0; i < 4; i++ {
		bridge.Sink(ctx, session, map[string]any{"seq": float64(i), "text": fmt.Sprintf("c-%d", i)})
	}

	srv, err := cluster.NewDeltaStreamServer(bridge)
	if err != nil {
		t.Fatalf("装配推送端点: %v", err)
	}
	hs := httptest.NewServer(srv)
	defer hs.Close()

	var (
		mu       sync.Mutex
		got      []string
		attempts int
	)
	onDelta := func(_ context.Context, _ string, payload map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if text := fmt.Sprintf("%v", payload["text"]); text == "c-1" && attempts == 2 {
			return fmt.Errorf("simulated consumer outage") // 首次投递 c-1 失败
		}
		got = append(got, fmt.Sprintf("%v", payload["text"]))
		return nil
	}
	client, err := cluster.NewDeltaStreamClient(hs.URL, session, 0,
		func(context.Context, uint64) error { return nil }, onDelta)
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(runCtx) }()

	deadline := time.Now().Add(8 * time.Second)
	var snapshot []string
	for {
		mu.Lock()
		snapshot = append([]string(nil), got...)
		att := attempts
		mu.Unlock()
		if len(snapshot) >= 4 && att >= 5 {
			break // 4 次成功 + 1 次失败重投
		}
		if time.Now().After(deadline) {
			cancel()
			_ = <-runDone
			t.Fatalf("失败重投未收敛: got=%v attempts=%d", snapshot, att)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	_ = <-runDone

	want := []string{"c-0", "c-1", "c-2", "c-3"}
	if len(snapshot) != len(want) {
		t.Fatalf("重投后成功送达集应恰一次（不丢不重）: got=%v", snapshot)
	}
	for i, w := range want {
		if snapshot[i] != w {
			t.Fatalf("片段序不对: got=%v", snapshot)
		}
	}
}

// TestPGDeltaPushDedupDuplicateFrames 对端重放同帧（at-least-once 语义下
// 合法）：消费方按（sessionID, 事件 id）幂等去重——重复帧不得二次投递。
// 用手写 SSE 桩构造重复帧（真端点按游标读不会重复，去重是对端义务的防御面）。
func TestPGDeltaPushDedupDuplicateFrames(t *testing.T) {
	var (
		mu  sync.Mutex
		got []string
		fed int
	)
	onDelta := func(_ context.Context, _ string, payload map[string]any) error {
		mu.Lock()
		defer mu.Unlock()
		fed++
		got = append(got, fmt.Sprintf("%v", payload["text"]))
		return nil
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		// id=1 同帧两次（对端重放），id=2 正常续序。
		fmt.Fprintf(w, "data: {\"id\":1,\"payload\":{\"text\":\"d-0\"}}\n\n")
		fmt.Fprintf(w, "data: {\"id\":1,\"payload\":{\"text\":\"d-0\"}}\n\n")
		fmt.Fprintf(w, "data: {\"id\":2,\"payload\":{\"text\":\"d-1\"}}\n\n")
		fl.Flush()
	}))
	defer stub.Close()
	client, err := cluster.NewDeltaStreamClient(stub.URL, "push-sess-5", 0,
		func(context.Context, uint64) error { return nil }, onDelta)
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}

	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Run(cctx); err != nil {
		t.Fatalf("消费循环: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if fed != 2 {
		t.Fatalf("重复帧应被去重（投递 2 次 = 恰一次/帧）: fed=%d got=%v", fed, got)
	}
	if len(got) != 2 || got[0] != "d-0" || got[1] != "d-1" {
		t.Fatalf("去重后片段不对: got=%v", got)
	}
}

// TestPGDeltaPushFallback 断线降级补读：端点不可达时 ReadFallback 与
// 长连接同一源同一游标口径——片段不丢（重连后由去重兜住不重）。
func TestPGDeltaPushFallback(t *testing.T) {
	dsn := deltaRequireDSN(t)
	ctx := context.Background()
	store := mustStoreForBridge(t, dsn)
	bridge, err := cluster.NewDeltaBridge(store.Events())
	if err != nil {
		t.Fatalf("装配桥接: %v", err)
	}
	const session = "push-sess-2"
	for i := 0; i < 2; i++ {
		bridge.Sink(ctx, session, map[string]any{"seq": float64(i)})
	}

	client, err := cluster.NewDeltaStreamClient("http://127.0.0.1:1", session, 0,
		func(context.Context, uint64) error { return nil },
		func(context.Context, string, map[string]any) error { return nil })
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}
	// 端点不可达（127.0.0.1:1 无服务）⇒ Run 应在重连退避中反复失败且
	// OnError 可见（静默吞等于「守卫看起来接上了」）。
	var sawErr syncMap
	client.OnError = func(err error) { sawErr.Store("seen", true) }
	runCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	_ = client.Run(runCtx)
	if _, ok := sawErr.Load("seen"); !ok {
		t.Fatal("断线失败应对 OnError 可见")
	}
	// 降级补读：同一游标口径，片段可达。
	evs, _, err := client.ReadFallback(ctx, bridge, 10)
	if err != nil || len(evs) != 2 {
		t.Fatalf("降级补读应拿到 2 片: n=%d err=%v", len(evs), err)
	}
	for _, ev := range evs {
		if ev.Type != eventbusTypeDelta() {
			t.Fatalf("桥接过滤后应全是增量片段: %s", ev.Type)
		}
	}
	if !strings.HasPrefix(session, "push-sess") {
		t.Fatal("unreachable")
	}
}

// syncMap 轻量并发替身（测试内只用 Store/Load）。
type syncMap struct {
	mu sync.Mutex
	m  map[string]any
}

func (s *syncMap) Store(k string, v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[string]any{}
	}
	s.m[k] = v
}

func (s *syncMap) Load(k string) (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	return v, ok
}

func eventbusTypeDelta() string { return "agent.content_delta" }

// mustStoreForBridge 一个独立 schema 的 pgstore.Store（判据事件源；用毕即删）。
func mustStoreForBridge(t *testing.T, dsn string) *pgstore.Store {
	t.Helper()
	admin, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer admin.Close()
	schema := deltaTestSchema(t, dsn)
	if err := pgstore.EnsureSchema(context.Background(), admin, schema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	pool := schemaPoolFor(t, dsn, schema)
	return pgstore.NewStore(pool)
}

// schemaPoolFor 指定 schema 的连接池（search_path 已指好）。
func schemaPoolFor(t *testing.T, dsn, schema string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("解析 DSN 失败: %v", err)
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("建连接池失败: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}
