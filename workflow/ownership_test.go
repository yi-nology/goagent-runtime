package workflow

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-kernel/coord"
	"github.com/yi-nology/goagent-kernel/taskboard"
	"github.com/yi-nology/goagent-kernel/taskboard/boardtest"

	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/sqliteadapter"
)

// sharedMemBoard 一块共享的内存任务板：两个执行者要争同一把租约，闸必须
// 落在同一份 Board 上（MemoryRunGate 每次建独立板——那适合单执行者自用）。
func sharedMemBoard(t *testing.T) taskboard.Board {
	t.Helper()
	board, err := coord.NewBoardAdapter(coord.NewMemoryBackend())
	if err != nil {
		t.Fatalf("内存任务板装配失败: %v", err)
	}
	return board
}

func mustGate(t *testing.T, board taskboard.Board, agent string) RunGate {
	t.Helper()
	g, err := BoardRunGate(board, taskboard.AgentID(agent))
	if err != nil {
		t.Fatalf("闸装配失败: %v", err)
	}
	return g
}

func mustOwner(t *testing.T, eng *Engine, gate RunGate, opts RunOwnerOptions) *RunOwner {
	t.Helper()
	o, err := NewRunOwner(eng, gate, opts)
	if err != nil {
		t.Fatalf("所有权装配失败: %v", err)
	}
	return o
}

// TestRunOwnerConstructionGuard 装配期校验：缺件与非法 TTL 必须 fail fast
// （TTL 零值在 kernel 口径里是「不限期」= 崩溃后永久占用，不许静默通过）。
func TestRunOwnerConstructionGuard(t *testing.T) {
	eng := mustEngine(t, newMemStore(t), mustGraph(t, ScriptNode("a", func(_ context.Context, _ Input) (Values, error) { return nil, nil })))
	g := mustGate(t, sharedMemBoard(t), "agent-a")

	if _, err := NewRunOwner(nil, g, RunOwnerOptions{TTL: time.Minute}); err == nil {
		t.Fatal("缺执行器应报错")
	}
	if _, err := NewRunOwner(eng, nil, RunOwnerOptions{TTL: time.Minute}); err == nil {
		t.Fatal("缺闸应报错")
	}
	for _, ttl := range []time.Duration{0, -time.Second} {
		if _, err := NewRunOwner(eng, g, RunOwnerOptions{TTL: ttl}); err == nil {
			t.Fatalf("TTL=%v 应报错（零/负值 = 不限期或倒计时）", ttl)
		}
	}
	if _, err := MemoryRunGate(""); err == nil {
		t.Fatal("空 agent 应报错")
	}
}

// TestRunOwnerConcurrentEntriesSingleWinner 并发双入口同一 runID：只有一个
// 推进生效，另一个拿到 ErrRunTaken（可判原因，不是静默丢推进）。
func TestRunOwnerConcurrentEntriesSingleWinner(t *testing.T) {
	store := newMemStore(t)
	started := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32
	g := mustGraph(t,
		ScriptNode("slow", func(_ context.Context, _ Input) (Values, error) {
			if runs.Add(1) == 1 {
				close(started) // 首个执行者进入慢节点
				<-release
			}
			return Values{"done": Bool(true)}, nil
		}),
	)
	eng := mustEngine(t, store, g)

	board := sharedMemBoard(t)
	ownerA := mustOwner(t, eng, mustGate(t, board, "agent-a"), RunOwnerOptions{TTL: time.Minute})
	ownerB := mustOwner(t, eng, mustGate(t, board, "agent-b"), RunOwnerOptions{TTL: time.Minute})

	type outcome struct {
		res *Result
		err error
	}
	aDone := make(chan outcome, 1)
	go func() {
		res, err := ownerA.Run(context.Background(), "run-1", nil)
		aDone <- outcome{res, err}
	}()
	<-started // A 已持租约并进入慢节点

	// B 的并发入口被所有权闸拒掉：可判原因，不静默、不假装成功。
	resB, err := ownerB.Run(context.Background(), "run-1", nil)
	if !errors.Is(err, ErrRunTaken) {
		t.Fatalf("并发入口应拿 ErrRunTaken，得到 %v", err)
	}
	if resB != nil {
		t.Fatalf("被拒入口不应有结果: %+v", resB)
	}

	close(release)
	outA := <-aDone
	if outA.err != nil || outA.res.Status != contract.StatusSucceeded {
		t.Fatalf("持有者入口应成功: res=%+v err=%v", outA.res, outA.err)
	}

	// 释放后 B 可正常进入（succeeded 的重跑短路返回缓存结果）。
	resB, err = ownerB.Run(context.Background(), "run-1", nil)
	if err != nil || resB.Status != contract.StatusSucceeded {
		t.Fatalf("释放后入口应成功: res=%+v err=%v", resB, err)
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("慢节点被执行了 %d 次（同一推进不得重做）", n)
	}
}

// TestRunOwnerWaitMode 等待语义：持有者归还后等待者拿到所有权；一直不归还
// 则等到预算耗尽返回 ErrRunTaken。
func TestRunOwnerWaitMode(t *testing.T) {
	store := newMemStore(t)
	g := mustGraph(t, ScriptNode("a", func(_ context.Context, _ Input) (Values, error) { return Values{"ok": Bool(true)}, nil }))
	eng := mustEngine(t, store, g)

	board := sharedMemBoard(t)
	holder, err := mustGate(t, board, "holder").Acquire(context.Background(), "run-wait", time.Minute)
	if err != nil {
		t.Fatalf("手动占闸失败: %v", err)
	}

	owner := mustOwner(t, eng, mustGate(t, board, "agent-b"), RunOwnerOptions{TTL: time.Minute, Wait: 5 * time.Second, Poll: 20 * time.Millisecond})
	released := make(chan struct{})
	go func() {
		<-time.After(100 * time.Millisecond) // 等待者先进轮询，再归还
		_ = holder.Release(context.Background())
		close(released)
	}()
	res, err := owner.Run(context.Background(), "run-wait", nil)
	<-released
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("等待模式应在持有者归还后成功: res=%+v err=%v", res, err)
	}

	// 不归还的持有者：预算耗尽返回 ErrRunTaken。
	stubborn, err := mustGate(t, board, "holder-2").Acquire(context.Background(), "run-wait", time.Minute)
	if err != nil {
		t.Fatalf("占闸失败: %v", err)
	}
	t.Cleanup(func() { _ = stubborn.Release(context.Background()) })
	ownerShort := mustOwner(t, eng, mustGate(t, board, "agent-c"), RunOwnerOptions{TTL: time.Minute, Wait: 150 * time.Millisecond, Poll: 20 * time.Millisecond})
	begin := time.Now()
	if _, err := ownerShort.Run(context.Background(), "run-wait", nil); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("预算耗尽应返回 ErrRunTaken: %v", err)
	}
	if elapsed := time.Since(begin); elapsed < 100*time.Millisecond {
		t.Fatalf("等待预算未生效（%v 就返回了）", elapsed)
	}
}

// clockedGateFactory 可注入时钟的闸形态（过期接管判据要能确定性触发）。
// 生产路径不得注入本地时钟（kernel issue #194 口径）；这里只进测试。
type clockedGateFactory func(t *testing.T) (RunGate, RunGate, func(time.Duration))

// memoryClockedFactory kernel coord 适配器 + 内存后端 + 假时钟。
func memoryClockedFactory(t *testing.T) (RunGate, RunGate, func(time.Duration)) {
	t.Helper()
	fake := &boardtest.FakeClock{}
	board, err := coord.NewBoardAdapter(coord.NewMemoryBackend())
	if err != nil {
		t.Fatalf("内存任务板装配失败: %v", err)
	}
	board.UseClock(fake.Now)
	return mustGate(t, board, "agent-a"), mustGate(t, board, "agent-b"), fake.Advance
}

// sqliteClockedFactory sqliteadapter 参考实现 + 假时钟（独立文件库）。
func sqliteClockedFactory(t *testing.T) (RunGate, RunGate, func(time.Duration)) {
	t.Helper()
	fake := &boardtest.FakeClock{}
	s, err := sqliteadapter.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("打开 SQLite 失败: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.EnsureSchema(t.Context()); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	board := s.Board()
	board.UseClock(fake.Now)
	return mustGate(t, board, "agent-a"), mustGate(t, board, "agent-b"), fake.Advance
}

// TestRunOwnerTakeoverAfterExpiry 持有者不释放（模拟崩溃）：租约到期他人
// 可接管；旧持有者迟到的释放被 ErrLeaseLost 拒收，不动摇新持有者。
func TestRunOwnerTakeoverAfterExpiry(t *testing.T) {
	t.Run("memory", func(t *testing.T) { runTakeover(t, memoryClockedFactory) })
	t.Run("sqlite", func(t *testing.T) { runTakeover(t, sqliteClockedFactory) })
}

func runTakeover(t *testing.T, factory clockedGateFactory) {
	t.Helper()
	gateA, gateB, advance := factory(t)
	ctx := context.Background()
	leaseA, err := gateA.Acquire(ctx, "run-crash", time.Hour)
	if err != nil {
		t.Fatalf("首次认领失败: %v", err)
	}
	if _, err := gateB.Acquire(ctx, "run-crash", time.Hour); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("活持有期内认领应被拒: %v", err)
	}

	advance(2 * time.Hour) // 持有者「崩溃」：租约到期，无人释放
	leaseB, err := gateB.Acquire(ctx, "run-crash", time.Hour)
	if err != nil {
		t.Fatalf("过期后接管应成功: %v", err)
	}

	// 旧持有者迟到的释放只认令牌：被拒且不影响新持有者。
	if err := leaseA.Release(ctx); !errors.Is(err, taskboard.ErrLeaseLost) {
		t.Fatalf("迟到释放应报 ErrLeaseLost: %v", err)
	}
	if _, err := gateA.Acquire(ctx, "run-crash", time.Hour); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("接管者的持有不应被迟到释放动摇: %v", err)
	}
	if err := leaseB.Release(ctx); err != nil {
		t.Fatalf("现任持有者归还应成功: %v", err)
	}
}

// TestRunOwnerResumeReturnToContention 挂起恢复路径的入口竞争：Resume 持有
// 期间，同 runID 的 Resume / ReturnTo 都拿 ErrRunTaken。
func TestRunOwnerResumeReturnToContention(t *testing.T) {
	store := newMemStore(t)
	resumed := make(chan struct{})
	proceed := make(chan struct{})
	var resumes atomic.Int32
	g := mustGraph(t,
		ScriptNode("prep", func(_ context.Context, _ Input) (Values, error) { return Values{"x": String("1")}, nil }),
		GateNode("approve", Gate{Prompt: "请审批"}),
		ScriptNode("after", func(_ context.Context, _ Input) (Values, error) {
			if resumes.Add(1) == 1 {
				close(resumed)
				<-proceed
			}
			return Values{"final": String("done")}, nil
		}),
	)
	eng := mustEngine(t, store, g)
	board := sharedMemBoard(t)
	ownerA := mustOwner(t, eng, mustGate(t, board, "agent-a"), RunOwnerOptions{TTL: time.Minute})
	ownerB := mustOwner(t, eng, mustGate(t, board, "agent-b"), RunOwnerOptions{TTL: time.Minute})
	ctx := context.Background()

	res, err := ownerA.Run(ctx, "gate-run", nil)
	if err != nil || res.Status != contract.StatusWaitingApproval {
		t.Fatalf("挂起应是正常结果: res=%+v err=%v", res, err)
	}
	token := res.PendingToken

	type outcome struct {
		res *Result
		err error
	}
	aDone := make(chan outcome, 1)
	go func() {
		r, e := ownerA.Resume(ctx, "gate-run", token, true, []byte("ok"))
		aDone <- outcome{r, e}
	}()
	<-resumed // A 已持租约并推进进慢节点

	if _, err := ownerB.Resume(ctx, "gate-run", token, true, []byte("ok")); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("并发 Resume 应被拒: %v", err)
	}
	if _, err := ownerB.ReturnTo(ctx, "gate-run", token, "prep", []byte("no")); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("并发 ReturnTo 应被拒: %v", err)
	}

	close(proceed)
	outA := <-aDone
	if outA.err != nil || outA.res.Status != contract.StatusSucceeded {
		t.Fatalf("持有者的 Resume 应成功: res=%+v err=%v", outA.res, outA.err)
	}
}

// TestRunOwnerThreeForms 内存 / SQLite / PG 三形态同一套判据：竞争拒绝、
// 归还再领。PG 用库端真实时钟判过期（TTL 1s + 足量余量）。
func TestRunOwnerThreeForms(t *testing.T) {
	type form struct {
		name  string
		board func(t *testing.T) taskboard.Board
	}
	forms := []form{
		{"memory", func(t *testing.T) taskboard.Board { return sharedMemBoard(t) }},
		{"sqlite", func(t *testing.T) taskboard.Board {
			s, err := sqliteadapter.Open(filepath.Join(t.TempDir(), "state.db"))
			if err != nil {
				t.Fatalf("打开 SQLite 失败: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			if err := s.EnsureSchema(t.Context()); err != nil {
				t.Fatalf("建表失败: %v", err)
			}
			return s.Board()
		}},
		{"pg", func(t *testing.T) taskboard.Board {
			return pgstore.NewBoardStore(pgPool(t))
		}},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			board := f.board(t)
			gateA := mustGate(t, board, "agent-a")
			gateB := mustGate(t, board, "agent-b")
			ctx := context.Background()

			// 活持有期内他人认领被拒（ErrRunTaken 可判）。
			lease, err := gateA.Acquire(ctx, "run-form", time.Minute)
			if err != nil {
				t.Fatalf("认领失败: %v", err)
			}
			if _, err := gateB.Acquire(ctx, "run-form", time.Minute); !errors.Is(err, ErrRunTaken) {
				t.Fatalf("活持有期内认领应被拒: %v", err)
			}
			// 归还后可再领（新租约新令牌）。
			if err := lease.Release(ctx); err != nil {
				t.Fatalf("归还失败: %v", err)
			}
			lease2, err := gateB.Acquire(ctx, "run-form", time.Minute)
			if err != nil {
				t.Fatalf("归还后认领应成功: %v", err)
			}
			// 双重归还：旧令牌已被新租约顶掉 ⇒ ErrLeaseLost（kernel 判据）。
			if err := lease.Release(ctx); !errors.Is(err, taskboard.ErrLeaseLost) {
				t.Fatalf("旧凭证的二次归还应被拒: %v", err)
			}
			if err := lease2.Release(ctx); err != nil {
				t.Fatalf("现任归还失败: %v", err)
			}
		})
	}
}

// TestPGOwnershipLeaseExpiryTakeover PG 形态的过期接管：租约到期（库端
// 时钟裁决）后他人可接管，旧持有者迟到释放被拒。真实 PG 判据，无库 skip。
func TestPGOwnershipLeaseExpiryTakeover(t *testing.T) {
	board := pgstore.NewBoardStore(pgPool(t))
	gateA := mustGate(t, board, "agent-a")
	gateB := mustGate(t, board, "agent-b")
	ctx := context.Background()

	leaseA, err := gateA.Acquire(ctx, "run-pg-crash", 1*time.Second)
	if err != nil {
		t.Fatalf("认领失败: %v", err)
	}
	time.Sleep(1500 * time.Millisecond) // 到期余量 ≈ 1.5 倍 TTL（库端时钟裁决）
	leaseB, err := gateB.Acquire(ctx, "run-pg-crash", time.Minute)
	if err != nil {
		t.Fatalf("过期后接管应成功: %v", err)
	}
	if err := leaseA.Release(ctx); !errors.Is(err, taskboard.ErrLeaseLost) {
		t.Fatalf("过期持有者的迟到释放应被拒: %v", err)
	}
	if err := leaseB.Release(ctx); err != nil {
		t.Fatalf("接管者归还失败: %v", err)
	}
}

// stubGate 包装真实闸、可注入存储故障的替身：只用于钉「收场释放失败必须
// 可见」——ErrLeaseLost（已被接管）属预期结果不算失败，其余错误不静默吞。
type stubGate struct {
	inner  RunGate
	relErr error // 注入到 Release 的存储故障（仅首次归还生效）
}

func (g *stubGate) Acquire(ctx context.Context, runID string, ttl time.Duration) (RunLease, error) {
	lease, err := g.inner.Acquire(ctx, runID, ttl)
	if err != nil {
		return nil, err
	}
	return &stubLease{inner: lease, g: g, first: true}, nil
}

type stubLease struct {
	inner RunLease
	g     *stubGate
	first bool
}

func (l *stubLease) Release(ctx context.Context) error {
	if l.first && l.g.relErr != nil {
		l.first = false
		return l.g.relErr
	}
	l.first = false
	return l.inner.Release(ctx)
}

// TestRunOwnerReleaseErrorSurfaces 收场释放的存储故障必须可见（OnReleaseError
// 回调），不做静默吞——静默吞会让「闸还回去了没有」无从判断。
func TestRunOwnerReleaseErrorSurfaces(t *testing.T) {
	board := sharedMemBoard(t)
	g := mustGraph(t, ScriptNode("a", func(_ context.Context, _ Input) (Values, error) { return Values{"ok": Bool(true)}, nil }))
	eng := mustEngine(t, newMemStore(t), g)

	var surfaced atomic.Int32
	inner := mustGate(t, board, "agent-a")
	gate := &stubGate{inner: inner, relErr: errors.New("simulated storage outage")}

	// 直连替身：归还报存储故障；租约没有被归还。
	lease, err := gate.Acquire(context.Background(), "run-rel", time.Minute)
	if err != nil {
		t.Fatalf("认领失败: %v", err)
	}
	if err := lease.Release(context.Background()); err == nil || err.Error() != "simulated storage outage" {
		t.Fatalf("注入的归还故障应原样可见: %v", err)
	}
	if n := surfaced.Load(); n != 0 {
		t.Fatalf("直连替身不走 Owner 回调（实际 %d 次）", n)
	}

	// 注入只坏一次：租约未被归还 ⇒ 仍被活持有（他人认领被拒——状态一致，
	// 没有「释放失败却被当成放开了」的错位）；宿主重试归还后成功。
	other := mustGate(t, board, "agent-b")
	if _, err := other.Acquire(context.Background(), "run-rel", time.Minute); !errors.Is(err, ErrRunTaken) {
		t.Fatalf("故障归还后租约应仍被活持有: %v", err)
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("重试归还应成功: %v", err)
	}

	// Owner 入口内同样的释放故障：入口结果不受影响，但故障经 OnReleaseError
	// 可见（不做静默吞）。结束时代理的闸任务仍被 agent-a 持有（TTL 内），
	// 本用例不再复用该 runID。
	surfacedGate := &stubGate{inner: mustGate(t, board, "agent-c"), relErr: errors.New("simulated storage outage")}
	owner := mustOwner(t, eng, surfacedGate, RunOwnerOptions{
		TTL: time.Minute,
		OnReleaseError: func(err error) {
			surfaced.Add(1)
		},
	})
	res, err := owner.Run(context.Background(), "run-rel-owner", nil)
	if err != nil || res.Status != contract.StatusSucceeded {
		t.Fatalf("Run 应成功（释放故障不影响入口结果）: res=%+v err=%v", res, err)
	}
	if n := surfaced.Load(); n != 1 {
		t.Fatalf("释放失败应回调一次，实际 %d 次", n)
	}
}
