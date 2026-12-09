package workflow

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/pgstore"
)

// pgPool 建一个独立 schema 的 PG 连接池（search_path 指向该 schema）。
// 没有 GAK_PGREF_DSN 时显式 skip（写明原因与起法），不伪造结果。
func pgPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("GAK_PGREF_DSN")
	if dsn == "" {
		t.Skipf("GAK_PGREF_DSN 未设置：PG 判据需要真实 PostgreSQL（不会在无库时伪造结果）。" +
			"起法：docker compose 起 postgres 后 " +
			"GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable go test ./workflow/ -run '^TestPG'")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	t.Cleanup(admin.Close)
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := admin.Ping(pingCtx); err != nil {
		t.Fatalf("PostgreSQL 不可达: %v", err)
	}
	schema, err := pgstore.NewSchema(ctx, admin)
	if err != nil {
		t.Fatalf("建 schema 失败: %v", err)
	}
	t.Cleanup(func() { _ = pgstore.DropSchema(context.Background(), admin, schema) })
	if err := pgstore.EnsureSchema(ctx, admin, schema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("解析 DSN 失败: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("建连接池失败: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// pgSnapStore 建一个独立 schema 的 PG 快照存储（与 pgPool 同一惯例）。
func pgSnapStore(t *testing.T) checkpoint.StoreCAS {
	t.Helper()
	return pgstore.NewStore(pgPool(t)).Snapshots()
}

// TestPGStaleReplicaResultRejected 真 PG 双副本：后收口的陈旧结果被
// kernel 的 StoreCAS 单调判据拒绝，不覆盖接管者已提交的进度。
//
// 形态：副本 A 先落首快照并卡在执行体里；副本 B 从同一快照起跑并先收口；
// A 回来后提交自己的序号——存储侧条件更新判它陈旧。
func TestPGStaleReplicaResultRejected(t *testing.T) {
	store := pgSnapStore(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	g := mustGraph(t,
		ScriptNode("slow", func(ctx context.Context, _ Input) (Values, error) {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return Values{"v": String("ok")}, nil
		}),
		ScriptNode("after", func(context.Context, Input) (Values, error) {
			return Values{"v": String("done")}, nil
		}, WithDependsOn("slow")),
	)
	engA := mustEngine(t, store, g)
	engB := mustEngine(t, store, g)
	input := Values{"seed": String("same")}

	errA := make(chan error, 1)
	go func() {
		_, err := engA.Run(context.Background(), "pg-race-1", input)
		errA <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("副本 A 没有进入执行体")
	}

	resB, errB := engB.Run(context.Background(), "pg-race-1", input)
	if errB != nil {
		t.Fatalf("副本 B 执行失败: %v", errB)
	}
	if resB.Status != contract.StatusSucceeded {
		t.Fatalf("副本 B 状态不对: %s", resB.Status)
	}

	close(release)
	err := <-errA
	if err == nil {
		t.Fatalf("陈旧副本的结果必须被拒，实际成功了")
	}
	if !errors.Is(err, checkpoint.ErrStaleSeq) {
		t.Fatalf("陈旧结果应命 kernel 的 ErrStaleSeq: %v", err)
	}
	snap, lerr := store.Load(context.Background(), "pg-race-1")
	if lerr != nil {
		t.Fatalf("读最终快照失败: %v", lerr)
	}
	if snap.Status != contract.StatusSucceeded {
		t.Fatalf("接管者的终态被陈旧副本覆盖了: %s", snap.Status)
	}
}

// TestPGRestartReadsPersistedValues 新执行器（模拟进程重启）从 PG 快照读出
// 输出与完成集：已完成节点不重跑，输出逐字可用（Value 的 JSON 形态经 PG
// 往返不变）。
func TestPGRestartReadsPersistedValues(t *testing.T) {
	store := pgSnapStore(t)
	var aCalls, bCalls atomic.Int32
	g := mustGraph(t,
		ScriptNode("a", func(context.Context, Input) (Values, error) {
			aCalls.Add(1)
			return Values{"qty": Int(7), "tags": MustJSON([]string{"x", "y"})}, nil
		}),
		ScriptNode("b", func(_ context.Context, in Input) (Values, error) {
			bCalls.Add(1)
			qty, err := in.Values["qty"].AsInt()
			if err != nil {
				return nil, err
			}
			return Values{"final": String("qty=" + strconv.FormatInt(qty, 10))}, nil
		}, WithInputs(map[string]Binding{"qty": BindTyped("a", "qty", TypeNumber)})),
	)
	ctx := context.Background()
	eng1 := mustEngine(t, store, g)
	res, err := eng1.Run(ctx, "pg-restart-1", Values{"seed": String("s")})
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("首跑失败: res=%+v err=%v", res, err)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatalf("首跑次数不对")
	}

	eng2 := mustEngine(t, store, g)
	res2, err := eng2.Run(ctx, "pg-restart-1", nil)
	if err != nil || res2.Status != contract.StatusSucceeded {
		t.Fatalf("重启后读缓存失败: res=%+v err=%v", res2, err)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatalf("重启后重放了已完成节点: a=%d b=%d", aCalls.Load(), bCalls.Load())
	}
	got, ok := res2.Output("b", "final")
	if !ok {
		t.Fatalf("PG 往返后输出缺失: %+v", res2.Outputs)
	}
	if s, _ := got.AsString(); s != "qty=7" {
		t.Fatalf("PG 往返后输出漂移: %q", s)
	}
}

// TestPGConcurrentGateResumeSingleWinner 真 PG 多副本：两个执行器用同一令牌
// 并发恢复同一人工闸，只能有一个赢家；输家拿可判的拒绝（陈旧/非挂起），
// 终态不被覆盖。
func TestPGConcurrentGateResumeSingleWinner(t *testing.T) {
	store := pgSnapStore(t)
	var decisions atomic.Int32
	g := mustGraph(t,
		GateNode("approve", Gate{
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				decisions.Add(1)
				return Values{"ok": Bool(true)}, nil
			},
		}),
	)
	engA := mustEngine(t, store, g)
	engB := mustEngine(t, store, g)
	ctx := context.Background()
	res, err := engA.Run(ctx, "pg-gate-race", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("挂起失败: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	type outcome struct {
		res *Result
		err error
	}
	out := make(chan outcome, 2)
	for _, eng := range []*Engine{engA, engB} {
		eng := eng
		go func() {
			r, e := eng.Resume(ctx, "pg-gate-race", token, true, nil)
			out <- outcome{res: r, err: e}
		}()
	}
	var okCount, errCount int
	for i := 0; i < 2; i++ {
		got := <-out
		if got.err == nil {
			okCount++
		} else {
			errCount++
			if !errors.Is(got.err, checkpoint.ErrStaleSeq) && !errors.Is(got.err, ErrNotAwaiting) {
				t.Fatalf("输家错误应可判: %v", got.err)
			}
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("并发决策必须单赢家: ok=%d err=%d", okCount, errCount)
	}
	snap, lerr := store.Load(ctx, "pg-gate-race")
	if lerr != nil {
		t.Fatal(lerr)
	}
	if snap.Status != contract.StatusSucceeded {
		t.Fatalf("最终状态不是 succeeded: %s", snap.Status)
	}
	if decisions.Load() < 1 {
		t.Fatalf("决策映射没有被调用")
	}
}
