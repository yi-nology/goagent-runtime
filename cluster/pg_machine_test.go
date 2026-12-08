package cluster_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件是远程执行机接待缝（issue #67）的**机器面证据**（真 PostgreSQL，
// 非替身）：
//
//   - TestRemoteMachineRegisterHeartbeatTTL  机器面存储：注册 → 心跳续期 +
//     负载自报 → TTL 过期未续判离线 → 未注册身份心跳硬失败 → 注销幂等；
//   - TestRemoteExecutorKeepsAliveWhileRunning  执行机面：运行期间心跳
//     一直顶住 TTL（跨过单个 TTL 窗口仍在线）；收尾注销即时离线；
//   - TestRemoteMachineConcurrencyCap  并发上限自报与执行侧同源（2 槽就
//     只认领 2 单）+ 在途负载自报 = 数出来的真值 + 凭机器身份认领；
//   - TestRemoteExecutorInflightSymmetryAfterPanic  在途计数对称性（#124）：
//     宿主工具执行体 panic 被 GoSafe 收编后，inflight 必须回到真值——一次
//     panic 不许让执行机永久假满载（负载虚报 + 槽位判零）；
//   - TestRemotePullInterop  拉取式派发与既有控制面/taskboard 原语互操作：
//     控制面投递、执行机凭身份认领执行、结果经事件面回传；与进程内 worker
//     并存抢活每单恰一次（认领原子性跨两个接待面成立）。
//
// 跳过边界与 pg_cluster_test.go 同口径：唯一的 skip 在环境入口（无 DSN），
// 场景本身硬失败。

// counterModel 按 Chat 调用次序铸造**互不相同**的工具调用 ID（第 N 次
// Chat ⇒ call-N）。多会话测试用它：默认幂等键 = callID，各会话各键才不会
// 撞副作用闸（fakeModel 的 stableID 是给「同会话接管重跑」用的，跨会话
// 共用同一个键反而会互相重放）。
type counterModel struct {
	mu    sync.Mutex
	calls int
	tool  string
	final string
}

func newCounterModel(tool, final string) *counterModel {
	return &counterModel{tool: tool, final: final}
}

func (m *counterModel) Chat(_ context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	n := m.calls + 1
	m.calls++
	m.mu.Unlock()
	// 历史里已有工具结果 ⇒ 模型给终答（真实模型的常态）。
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleTool {
			return chat.ChatResponse{Content: m.final}, nil
		}
	}
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{
		ID: fmt.Sprintf("call-%d", n), Name: m.tool, Arguments: "{}",
	}}}, nil
}

// gateN 测试侧的放行闸：每个进入执行体的工具调用报到一次（并计入施加
// 次数），卡在 proceed 上等放行（close(proceed) 一起放行）。施加计数在
// 报到之前：被封口重跑的场景下计数语义与 countingTool 同款。
type gateN struct {
	entered chan struct{}
	proceed chan struct{}
	applied atomic.Int64
}

func newGateN() *gateN {
	return &gateN{entered: make(chan struct{}, 16), proceed: make(chan struct{})}
}

func (g *gateN) tool() pipeline.Tool {
	return pipeline.Tool{
		Name: "闸门",
		Handler: func(ctx context.Context, _ []byte) (string, error) {
			g.applied.Add(1)
			select {
			case g.entered <- struct{}{}:
			default:
			}
			select {
			case <-g.proceed:
				return "ok", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
	}
}

// waitEntries 等工具执行体报到 n 次（超时即失败——进不去说明任务没被认领）。
func (g *gateN) waitEntries(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-g.entered:
		case <-time.After(10 * time.Second):
			t.Fatalf("工具执行体 10s 内只报到 %d/%d 次（任务没被认领执行）", i, n)
		}
	}
}

// pollMachine 轮询执行机登记快照直到谓词成立（心跳/登记是异步节拍，
// 轮询窗口给足；超时打印最后一次快照）。
func pollMachine(t *testing.T, m *pgstore.MachineStore, id string, want func(pgstore.Machine) bool) pgstore.Machine {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	var last pgstore.Machine
	for time.Now().Before(deadline) {
		mc, err := m.Get(ctx, id)
		if err == nil {
			last = mc
			if want(mc) {
				return mc
			}
		}
		if !sleepTest(100 * time.Millisecond) {
			break
		}
	}
	t.Fatalf("执行机 %s 的登记快照 5s 内未达预期：got=%+v", id, last)
	return last
}

// sleepTest 睡一段（测试轮询步长）。
func sleepTest(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-context.Background().Done():
		return false
	}
}

// TestRemoteMachineRegisterHeartbeatTTL 机器面存储判据（MachineStore 直测）。
func TestRemoteMachineRegisterHeartbeatTTL(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer pool.Close()
	if err := pgstore.EnsureSchema(ctx, pool, schema); err != nil {
		t.Fatalf("建参考表失败: %v", err)
	}
	if _, err := pool.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatalf("切 schema 失败: %v", err)
	}
	machines := pgstore.NewMachineStore(pool)

	// 注册 → 在线，labels/上限可见（labels 是中性标签位：框架搬运，宿主解释）。
	err = machines.Register(ctx, "m-1", pgstore.MachineInfo{
		Labels:        map[string]string{"region": "cn-north", "pool": "heavy"},
		MaxConcurrent: 4,
	}, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("注册失败: %v", err)
	}
	mc, err := machines.Get(ctx, "m-1")
	if err != nil {
		t.Fatalf("读登记快照失败: %v", err)
	}
	if !mc.Online {
		t.Fatal("刚注册的执行机应在线（until = 注册时刻 + ttl）")
	}
	if mc.MaxConcurrent != 4 {
		t.Fatalf("自报并发上限不对：got=%d want=4", mc.MaxConcurrent)
	}
	if mc.Labels["region"] != "cn-north" || mc.Labels["pool"] != "heavy" {
		t.Fatalf("标签位往返不对：got=%v", mc.Labels)
	}

	// 心跳：续期 + 负载自报（如实声明——上报的是执行侧数出来的在途数）。
	if err := machines.Heartbeat(ctx, "m-1", 2, 300*time.Millisecond); err != nil {
		t.Fatalf("心跳失败: %v", err)
	}
	mc, err = machines.Get(ctx, "m-1")
	if err != nil {
		t.Fatalf("读登记快照失败: %v", err)
	}
	if !mc.Online || mc.InFlight != 2 {
		t.Fatalf("心跳后快照不对：online=%v inflight=%d（want true/2）", mc.Online, mc.InFlight)
	}

	// TTL 过期未续 ⇒ 判离线（判定用存储时钟；登记行留档，重新注册即复活）。
	time.Sleep(450 * time.Millisecond)
	mc, err = machines.Get(ctx, "m-1")
	if err != nil {
		t.Fatalf("读登记快照失败: %v", err)
	}
	if mc.Online {
		t.Fatalf("TTL 过期未续应判离线（until=%s）", mc.Until)
	}
	if mc.MaxConcurrent != 4 || len(mc.Labels) != 2 {
		t.Fatalf("离线不该抹掉登记面（自报面留档）：got=%+v", mc)
	}

	// 未注册身份的心跳显式硬失败（身份被外部注销后继续「心跳成功」会让
	// 执行机误以为自己仍在线）。
	err = machines.Heartbeat(ctx, "ghost", 0, time.Second)
	if err == nil || !errors.Is(err, pgstore.ErrMachineNotFound) {
		t.Fatalf("未注册身份的心跳应报 ErrMachineNotFound：got=%v", err)
	}

	// 重注册 = 复活 + 覆盖自报面。
	if err := machines.Register(ctx, "m-1", pgstore.MachineInfo{MaxConcurrent: 9}, time.Second); err != nil {
		t.Fatalf("重注册失败: %v", err)
	}
	mc, err = machines.Get(ctx, "m-1")
	if err != nil {
		t.Fatalf("读登记快照失败: %v", err)
	}
	if !mc.Online || mc.MaxConcurrent != 9 || mc.InFlight != 0 {
		t.Fatalf("重注册应复活并覆盖自报面：got=%+v", mc)
	}

	// 注销幂等：确保不在——目标本就不在时也成功。
	if err := machines.Deregister(ctx, "m-1"); err != nil {
		t.Fatalf("注销失败: %v", err)
	}
	if err := machines.Deregister(ctx, "m-1"); err != nil {
		t.Fatalf("重复注销应幂等成功: %v", err)
	}
	got, err := machines.List(ctx)
	if err != nil {
		t.Fatalf("读清单失败: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("注销后清单应空：got=%+v", got)
	}
}

// TestRemoteExecutorKeepsAliveWhileRunning 运行期间心跳一直顶住 TTL
// （跨过单个 TTL 窗口仍在线——续约失灵的话到点就offline了）；优雅收尾
// 显式注销，即时离线（不等 TTL）。
func TestRemoteExecutorKeepsAliveWhileRunning(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	e, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-keepalive",
		Model:             &fakeModel{errAt: -1, toolName: "计数器", final: "完成"},
		Tools:             []pipeline.Tool{countingTool("计数器", &applied)},
		MaxConcurrent:     1,
		LeaseTTL:          2 * time.Second,
		PollInterval:      50 * time.Millisecond,
		HeartbeatTTL:      400 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配执行机失败: %v", err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatalf("启动执行机失败: %v", err)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatalf("切 schema 失败: %v", err)
	}
	machines := pgstore.NewMachineStore(pool)

	// 在线且自报面上报的是装配值（如实声明：上报值 = 执行槽装配数）。
	mc := pollMachine(t, machines, "rm-keepalive", func(m pgstore.Machine) bool { return m.Online })
	if mc.MaxConcurrent != 1 {
		t.Fatalf("自报并发上限不对：got=%d want=1", mc.MaxConcurrent)
	}

	// 跑过 2 个 TTL 窗口（= 20 拍心跳）：任何一拍断续都会被 TTL 判离线。
	time.Sleep(800 * time.Millisecond)
	mc, err = machines.Get(ctx, "rm-keepalive")
	if err != nil {
		t.Fatalf("读登记快照失败: %v", err)
	}
	if !mc.Online {
		t.Fatalf("运行中的执行机被误判离线（心跳续约失灵？until=%s）", mc.Until)
	}

	// 优雅收尾：显式注销 ⇒ 即时离线（登记行删除，不等 TTL 到点）。
	if err := e.CloseGraceful(ctx); err != nil {
		t.Fatalf("优雅收尾失败: %v", err)
	}
	if _, err := machines.Get(ctx, "rm-keepalive"); !errors.Is(err, pgstore.ErrMachineNotFound) {
		t.Fatalf("收尾后应已注销：got=%v", err)
	}
	// 重复收尾幂等。
	if err := e.CloseGraceful(ctx); err != nil {
		t.Fatalf("重复收尾应幂等: %v", err)
	}
}

// TestRemoteMachineConcurrencyCap 并发上限自报与执行侧同源：声明 2 槽就
// 只同时认领 2 单（第 3 单留在板上）；心跳里的在途负载 = 数出来的真值；
// 任务行的 owner 是机器身份（凭身份认领）。
func TestRemoteMachineConcurrencyCap(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	gate := newGateN()
	model := newCounterModel("闸门", "完成")
	e, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-cap",
		Labels:            map[string]string{"tier": "gpu"},
		Model:             model,
		Tools:             []pipeline.Tool{gate.tool()},
		MaxConcurrent:     2,
		LeaseTTL:          2 * time.Second,
		PollInterval:      50 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配执行机失败: %v", err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatalf("启动执行机失败: %v", err)
	}
	// 放行只关一次（主体放行 + defer 兜底放行，双重 close 会 panic）。
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.proceed) }) }
	defer func() {
		release() // 兜底放行，防 defer 顺序把用例吊死
		_ = e.Close()
	}()

	// 控制面：只投递不执行（New 起 Faces、不起 worker 池）——派发全部交给
	// 执行机拉取。
	control, err := cluster.New(ctx, cluster.Config{
		Model:       model,
		Tools:       []pipeline.Tool{gate.tool()},
		WaitTimeout: 30 * time.Second,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面失败: %v", err)
	}
	defer control.Close()
	for i := 0; i < 3; i++ {
		if err := control.Submit(ctx, fmt.Sprintf("sess-cap-%d", i), "跑一单"); err != nil {
			t.Fatalf("投递失败: %v", err)
		}
	}

	// 前两单进执行体并卡闸。
	gate.waitEntries(t, 2)

	// 板上判据：恰 2 单被认领且 owner 是机器身份，第 3 单留在 open
	// （并发上限是执行侧的硬边界，不是报表数字）。
	board := control.Board()
	claimed, open := 0, 0
	deadline := time.Now().Add(5 * time.Second)
	owners := map[string]int{}
	for time.Now().Before(deadline) {
		tasks, err := board.List(ctx)
		if err != nil {
			t.Fatalf("读任务板失败: %v", err)
		}
		claimed, open = 0, 0
		owners = map[string]int{}
		for _, ts := range tasks {
			switch ts.State {
			case taskboard.StateClaimed:
				claimed++
				owners[string(ts.Owner)]++
			case taskboard.StateOpen:
				open++
			}
		}
		if claimed == 2 && open == 1 {
			break
		}
		if !sleepTest(50 * time.Millisecond) {
			break
		}
	}
	if claimed != 2 || open != 1 {
		t.Fatalf("并发上限失效：claimed=%d open=%d（want 2/1）", claimed, open)
	}
	if len(owners) != 1 || owners["rm-cap"] != 2 {
		t.Fatalf("认领身份不对：want 全部 owner=rm-cap，got=%v", owners)
	}

	// 负载自报：在途 2（心跳是数出来的真值，等一拍心跳落地）。
	mc := pollMachine(t, e.Machines(), "rm-cap", func(m pgstore.Machine) bool { return m.InFlight == 2 })
	if !mc.Online || mc.MaxConcurrent != 2 {
		t.Fatalf("登记快照不对：online=%v max=%d（want true/2）", mc.Online, mc.MaxConcurrent)
	}
	if e.InFlight() != 2 {
		t.Fatalf("进程内在途计数与心跳上报应同源：got=%d want=2", e.InFlight())
	}

	// 放行 → 3 单全部完成，结果经事件面回传给控制面（拉取式执行的回传
	// 与进程内 worker 同一面）。
	release()
	for i := 0; i < 3; i++ {
		res, err := control.Wait(ctx, fmt.Sprintf("sess-cap-%d", i))
		if err != nil {
			t.Fatalf("等待结果失败（sess-cap-%d）: %v", i, err)
		}
		if res.Status != "succeeded" || res.Final != "完成" {
			t.Fatalf("结果不对（sess-cap-%d）：got=%+v", i, res)
		}
	}
	if got := gate.applied.Load(); got != 3 {
		t.Fatalf("工具施加次数不对：got=%d want=3（每单恰一次）", got)
	}
	// 收尾前负载回落（最后一拍心跳报 0——不把放行后的空转当成在途）。
	pollMachine(t, e.Machines(), "rm-cap", func(m pgstore.Machine) bool { return m.InFlight == 0 })

	// 优雅收尾：排空在途 + 显式注销。
	if err := e.CloseGraceful(ctx); err != nil {
		t.Fatalf("优雅收尾失败: %v", err)
	}
}

// TestRemotePullInterop 拉取式派发与既有面的互操作：
//
//  1. 控制面（不起 worker）投递 → 执行机凭身份认领执行 → 结果经事件面
//     回传（控制面 Wait 取回，与进程内 worker 同一面）；
//  2. 与进程内 worker 并存抢活：认领原子性跨两个接待面成立——每单恰被
//     一个执行体认领、工具恰施加一次。
func TestRemotePullInterop(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	tool := countingTool("计数器", &applied)

	// ① 控制面只投递，执行机拉取执行。
	model := newCounterModel("计数器", "远程完成")
	e, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-interop",
		Model:             model,
		Tools:             []pipeline.Tool{tool},
		LeaseTTL:          2 * time.Second,
		PollInterval:      50 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配执行机失败: %v", err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatalf("启动执行机失败: %v", err)
	}
	control, err := cluster.New(ctx, cluster.Config{
		Model:       model,
		Tools:       []pipeline.Tool{tool},
		WaitTimeout: 30 * time.Second,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面失败: %v", err)
	}
	res, err := control.Run(ctx, "sess-remote-1", "远程跑一单")
	if err != nil {
		t.Fatalf("投递+等待失败: %v", err)
	}
	if res.Status != "succeeded" || res.Final != "远程完成" {
		t.Fatalf("结果不对：got=%+v", res)
	}
	if got := applied.Load(); got != 1 {
		t.Fatalf("工具施加次数不对：got=%d want=1", got)
	}
	if err := e.CloseGraceful(ctx); err != nil {
		t.Fatalf("执行机收尾失败: %v", err)
	}
	if err := control.Close(); err != nil {
		t.Fatalf("控制面收尾失败: %v", err)
	}

	// ② 与进程内 worker 并存抢活（新 schema，互不串味）。
	schema2 := testSchema(t, dsn)
	model2 := newCounterModel("计数器", "完成")
	var applied2 atomic.Int64
	tool2 := countingTool("计数器", &applied2)
	local, err := cluster.New(ctx, cluster.Config{
		Model:        model2,
		Tools:        []pipeline.Tool{tool2},
		Workers:      2,
		LeaseTTL:     2 * time.Second,
		PollInterval: 50 * time.Millisecond,
		WaitTimeout:  30 * time.Second,
		Schema:       schema2,
	}, dsn)
	if err != nil {
		t.Fatalf("装配本地副本失败: %v", err)
	}
	defer local.Close()
	if err := local.Start(ctx); err != nil {
		t.Fatalf("启动本地 worker 池失败: %v", err)
	}
	remote, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-interop-2",
		Model:             model2,
		Tools:             []pipeline.Tool{tool2},
		LeaseTTL:          2 * time.Second,
		PollInterval:      50 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema2,
	}, dsn)
	if err != nil {
		t.Fatalf("装配远程执行机失败: %v", err)
	}
	if err := remote.Start(ctx); err != nil {
		t.Fatalf("启动远程执行机失败: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := local.Run(ctx, fmt.Sprintf("sess-both-%d", i), "谁领到谁跑"); err != nil {
			t.Fatalf("投递+等待失败（sess-both-%d）: %v", i, err)
		}
	}
	if got := applied2.Load(); got != 3 {
		t.Fatalf("并存抢活出现重复执行或漏执行：applied=%d want=3", got)
	}
	if err := remote.CloseGraceful(ctx); err != nil {
		t.Fatalf("远程执行机收尾失败: %v", err)
	}
}

// TestRemoteExecutorInflightSymmetryAfterPanic 在途计数的增减必须**对称**
// （issue #124）：一次 panic 之后 inflight 必须回到真值。
//
// 形态：宿主工具执行体 panic ⇒ panic 穿过 agentloop 与 runClaimedTask 冲到
// pullLoop ⇒ 被外层 async.GoSafe 收编（进程不死，执行槽退场）。
//
// 判据：panic 若把在途计数永久留在 1 ⇒ 心跳负载虚报 + matchTask 槽位判零
// ⇒ 该执行机从此接不到「要槽位」的任务（一次 panic = 永久假满载），而
// 外部没有任何信号（负载看起来只是「满」）。
//
// 边界：本用例只钉计数对称性。panic 本身被 GoSafe 收敛是对的，不改 panic
// 传播口径（执行槽退场后的接管语义不在本单范围内）。
func TestRemoteExecutorInflightSymmetryAfterPanic(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	// 工具执行体：第一次调用 panic（注入宿主侧 panic），之后正常返回。
	var calls atomic.Int64
	panicked := make(chan struct{}, 8)
	tool := pipeline.Tool{
		Name: "炸一次",
		Handler: func(context.Context, []byte) (string, error) {
			if calls.Add(1) == 1 {
				panicked <- struct{}{}
				panic("注入：宿主工具执行体 panic")
			}
			return "ok", nil
		},
	}
	model := newCounterModel("炸一次", "完成")

	e, err := cluster.NewRemoteExecutor(ctx, cluster.RemoteConfig{
		ID:                "rm-panic",
		Model:             model,
		Tools:             []pipeline.Tool{tool},
		MaxConcurrent:     2,
		LeaseTTL:          2 * time.Second,
		PollInterval:      50 * time.Millisecond,
		HeartbeatTTL:      time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Schema:            schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配执行机失败: %v", err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatalf("启动执行机失败: %v", err)
	}
	defer func() { _ = e.Close() }()

	// 控制面：只投递不执行（New 起 Faces、不起 worker 池）——执行全部交给
	// 执行机拉取。
	control, err := cluster.New(ctx, cluster.Config{
		Model:       model,
		Tools:       []pipeline.Tool{tool},
		WaitTimeout: 30 * time.Second,
		Schema:      schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配控制面失败: %v", err)
	}
	defer control.Close()

	if err := control.Submit(ctx, "sess-panic", "跑一单"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	// 等 panic 真的发生（工具执行体进到那一行）。
	select {
	case <-panicked:
	case <-time.After(15 * time.Second):
		t.Fatal("工具执行体没被调到（任务没被认领执行）")
	}

	// ★ 判据：panic 之后在途计数必须回到 0（幽灵计数 ⇒ 永久假满载）。
	deadline := time.Now().Add(15 * time.Second)
	for {
		got := e.InFlight()
		if got == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("一次 panic 后在途计数永久虚高：got=%d want=0（负载虚报 + 槽位判零 ⇒ 执行机永久假满载）", got)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 执行机仍接任务：panic 之后再投一单，跑得起来（槽位没被判零）。
	if err := control.Submit(ctx, "sess-panic-2", "再跑一单"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	res, err := control.Wait(ctx, "sess-panic-2")
	if err != nil {
		t.Fatalf("等待结果失败（sess-panic-2）: %v", err)
	}
	if res.Status != "succeeded" {
		t.Fatalf("panic 之后执行机仍应能接任务：got=%+v", res)
	}
}
