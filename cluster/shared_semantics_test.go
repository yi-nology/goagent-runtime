package cluster

// shared_semantics_test.go —— 共享语义跨执行面对账（issue #176）。
//
// 本文件是**内存形态**的跨面对账用例：同一条共享语义，在两条执行面
// （workflow 定步执行模型 / cluster 多副本形态）上喂同一份输入形状，
// 比对「同终态口径 + 同事件形状」。
//
// # 为什么 cluster 侧在内存形态用 agentloop.Loop
//
// cluster 形态的**执行引擎**就是 agentloop.Loop（cluster/worker.go:158 的
// newExecLoop 装配的就是它）；cluster 在它之外加的是 **PG 专属的分布式
// 部分**（任务板认领、租约、收场同事务）——那部分没有替身可证，由
// shared_semantics_pg_test.go 在真 PG 上对账。
// 内存形态能对账的是两侧**共享的语义内核**：快照序号单调、挂起锚点精确
// 匹配、审批 fail-closed、取消不落终态、事件载荷身份键、终态词表。
//
// # 与 docs/SHARED-SEMANTICS.md 的关系
//
// 本文件的用例名是该文档「机器登记段」里逐条登记的一致性断言；文档登记的
// file:line 由 scripts/check-shared-semantics.sh 逐条核对。任一侧语义变了，
// 用例会红 ⇒ 文档必须同步改。

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/artifact"
	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/sop"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/pipeline"
	"github.com/yi-nology/goagent-runtime/storage"
	"github.com/yi-nology/goagent-runtime/workflow"
)

// ── 夹具 ────────────────────────────────────────────────────────────────────

// sharedEvent 一次事件（两侧读面的同一形状）。
type sharedEvent struct {
	SessionID string
	Type      string
	Payload   map[string]any
}

// sharedRecorder 事件记录面。workflow.Emitter 与 agentloop.Emitter 同形
// （Publish(ctx, sessionID, caseID, stepID, typ, level, payload)）⇒ 一个
// 记录器同时满足两侧的发射面。
type sharedRecorder struct {
	mu     sync.Mutex
	events []sharedEvent
}

func (r *sharedRecorder) Publish(_ context.Context, sessionID, _ string, _ *uint64, typ, _ string, payload map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := make(map[string]any, len(payload))
	for k, v := range payload {
		cp[k] = v
	}
	r.events = append(r.events, sharedEvent{SessionID: sessionID, Type: typ, Payload: cp})
	return nil
}

func (r *sharedRecorder) all() []sharedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sharedEvent(nil), r.events...)
}

func (r *sharedRecorder) countOf(typ string) int {
	n := 0
	for _, ev := range r.all() {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

// sharedModel 脚本化模型：第 N 次 Chat 返回 script[N]。
//
// errAt 语义（本仓约定）：-1 = 不注入错误；>= 0 = 该次调用（0 基）报错。
// blockAt：>= 0 时该次调用挂到 ctx 结束（模拟「执行在模型调用中被中断」），
// entered 在挂起开始时通知一次（用例据此取消 ctx，不靠 sleep）。
type sharedModel struct {
	mu      sync.Mutex
	script  []chat.ChatResponse
	errAt   int
	blockAt int
	entered chan struct{}
	calls   int
	last    chat.ChatRequest
}

func (m *sharedModel) Chat(ctx context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	idx := m.calls
	m.calls++
	m.last = req
	m.mu.Unlock()
	if m.errAt >= 0 && idx == m.errAt {
		return chat.ChatResponse{}, errors.New("注入的模型错误")
	}
	if m.blockAt >= 0 && idx == m.blockAt {
		if m.entered != nil {
			select {
			case m.entered <- struct{}{}:
			default:
			}
		}
		<-ctx.Done()
		return chat.ChatResponse{}, ctx.Err()
	}
	if idx < len(m.script) {
		return m.script[idx], nil
	}
	return chat.ChatResponse{Content: "兜底终答"}, nil
}

// lastRequest 取最后一次模型请求（续跑是否带上历史用得上）。
func (m *sharedModel) lastRequest() chat.ChatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

// sharedControl 控制面替身：前几次 Poll 返回空（让执行真的跑起来），
// 之后每次返回一条取消信号。
type sharedControl struct {
	mu     sync.Mutex
	polls  int
	after  int
	signal agentloop.Signal
}

func (c *sharedControl) Poll(_ context.Context, _ string) ([]agentloop.Signal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.polls++
	if c.polls <= c.after {
		return nil, nil
	}
	return []agentloop.Signal{c.signal}, nil
}

func (c *sharedControl) Ack(_ context.Context, _ string, _ []string) error {
	return nil
}

// sharedBinder 产物引用接缝替身（workflow 侧 K-03 失效传播的宿主实现面）。
type sharedBinder struct {
	records map[string]sop.StepRecord
	current map[string]artifact.Ref
}

func (b *sharedBinder) Records(_ context.Context, _ string) (map[string]sop.StepRecord, error) {
	return b.records, nil
}

func (b *sharedBinder) CurrentRefs(_ context.Context, _ string) (map[string]artifact.Ref, error) {
	return b.current, nil
}

// mustSharedGraph 建图（失败即测试失败）。
func mustSharedGraph(t *testing.T, nodes ...workflow.Node) *workflow.Graph {
	t.Helper()
	g, err := workflow.NewGraph(nodes...)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	return g
}

// sharedWorkflowEngine 装配 workflow 面执行器（内存存储面）。
func sharedWorkflowEngine(t *testing.T, store checkpoint.StoreCAS, g *workflow.Graph, rec *sharedRecorder) *workflow.Engine {
	t.Helper()
	eng, err := workflow.New(workflow.Config{Store: store, Emitter: rec}, g)
	if err != nil {
		t.Fatalf("装配 workflow 执行器失败: %v", err)
	}
	return eng
}

// sharedClusterFace 装配 cluster 形态的执行引擎（agentloop.Loop）——
// 与 cluster/worker.go:158 的 newExecLoop 同一份装配口径，只是存储面换内存。
func sharedClusterFace(t *testing.T, m chat.Model, tools []pipeline.Tool, rec *sharedRecorder) (*agentloop.Loop, *storage.Mem) {
	t.Helper()
	mem := storage.NewMem()
	loop, err := sharedClusterFaceOn(t, mem, m, tools, rec)
	if err != nil {
		t.Fatalf("装配回合循环失败: %v", err)
	}
	return loop, mem
}

// sharedClusterFaceOn 在**既有存储面**上装配 cluster 形态的执行引擎
// （续跑场景：换执行器不换存储 = 模拟副本接管/进程重启）。
func sharedClusterFaceOn(t *testing.T, mem *storage.Mem, m chat.Model, tools []pipeline.Tool, rec *sharedRecorder) (*agentloop.Loop, error) {
	t.Helper()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, tools)
	if err != nil {
		t.Fatalf("建工具管线失败: %v", err)
	}
	loop, err := agentloop.New(agentloop.Config{
		Model:   m,
		Tools:   pipe,
		Store:   mem.Checkpoints(),
		Emitter: rec,
	})
	if err != nil {
		t.Fatalf("装配回合循环失败: %v", err)
	}
	return loop, nil
}

// sharedCalcTool 计数工具（施加次数的证据面）。
func sharedCalcTool(applied *atomic.Int32) pipeline.Tool {
	return pipeline.Tool{
		Name: "calc",
		Safe: true,
		Handler: func(context.Context, []byte) (string, error) {
			applied.Add(1)
			return "ok", nil
		},
	}
}

// sharedToolCall 一次工具请求（固定调用 ID，便于断言幂等键）。
func sharedToolCall(id, name string) chat.ChatResponse {
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{ID: id, Name: name, Arguments: "{}"}}}
}

// ── S1 Run 身份 ─────────────────────────────────────────────────────────────

// TestSharedRunIdentitySameAcrossFaces Run 身份共享面：两侧都用「调用方给的
// ID」当会话/快照身份；分立面：执行身份（结果与事件载荷里的 run_id）取源
// 不同——workflow 复用稳定的 runID，cluster 每次执行新铸。
//
// 分立面被本用例**显式钉住**：任一侧改动执行身份取源，本用例即红 ⇒
// docs/SHARED-SEMANTICS.md 的分立裁决必须同步改。
func TestSharedRunIdentitySameAcrossFaces(t *testing.T) {
	ctx := context.Background()
	const runID = "shared-run-1"
	const sessionID = "shared-sess-1"

	// ── workflow 面 ──
	wrec := &sharedRecorder{}
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("only", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("ok")}, nil
		}),
	), wrec)
	wres, err := weng.Run(ctx, runID, nil)
	if err != nil {
		t.Fatalf("workflow 面执行失败: %v", err)
	}
	if wres.RunID != runID {
		t.Fatalf("workflow 结果身份不对: got=%q want=%q", wres.RunID, runID)
	}
	wsnap, err := wstore.Load(ctx, runID)
	if err != nil {
		t.Fatalf("读 workflow 快照失败: %v", err)
	}
	if wsnap.RunID != runID {
		t.Fatalf("workflow 快照身份不对: got=%q want=%q", wsnap.RunID, runID)
	}
	for _, ev := range wrec.all() {
		if got, _ := ev.Payload["run_id"].(string); got != runID {
			t.Fatalf("workflow 事件缺 run_id 身份: type=%s payload=%v", ev.Type, ev.Payload)
		}
	}

	// ── cluster 面（执行引擎 = agentloop.Loop）──
	crec := &sharedRecorder{}
	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{{Content: "终答"}}}
	cloop, cmem := sharedClusterFace(t, cmodel, nil, crec)
	cres, err := cloop.Run(ctx, sessionID, "跑一下")
	if err != nil {
		t.Fatalf("cluster 面执行失败: %v", err)
	}
	csnap, err := cmem.Checkpoints().Load(ctx, sessionID)
	if err != nil {
		t.Fatalf("读 cluster 快照失败: %v", err)
	}
	if csnap.RunID != sessionID {
		t.Fatalf("cluster 快照身份不对: got=%q want=%q", csnap.RunID, sessionID)
	}
	// 分立面：cluster 的执行身份每次执行新铸（≠ 会话身份）。
	if cres.RunID == "" || cres.RunID == sessionID {
		t.Fatalf("cluster 执行身份应每次新铸（分立边界，workflow 侧是稳定 runID）: got=%q session=%q",
			cres.RunID, sessionID)
	}
	var firstRunID string
	for _, ev := range crec.all() {
		got, _ := ev.Payload["run_id"].(string)
		if got == "" {
			t.Fatalf("cluster 事件缺 run_id 身份: type=%s payload=%v", ev.Type, ev.Payload)
		}
		if firstRunID == "" {
			firstRunID = got
		}
		if got != firstRunID {
			t.Fatalf("同一次执行的事件身份不一致: %q vs %q", got, firstRunID)
		}
	}
	if firstRunID != cres.RunID {
		t.Fatalf("事件身份与结果身份应同源: events=%q result=%q", firstRunID, cres.RunID)
	}
}

// ── S2 Checkpoint 恢复 ──────────────────────────────────────────────────────

// TestSharedCheckpointResumeSameAcrossFaces Checkpoint 恢复共享面：两侧在
// 「执行被打断」之后都**不落终态快照**，同 ID 再执行都从已落快照续跑
// （已完成的工作不重做），且快照序号严格递增。
func TestSharedCheckpointResumeSameAcrossFaces(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	wctx, wcancel := context.WithCancel(context.Background())
	var aCalls, bCalls atomic.Int32
	var bOnce atomic.Bool
	wstore := storage.NewMem().Checkpoints()
	wg := mustSharedGraph(t,
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			aCalls.Add(1)
			return workflow.Values{"v": workflow.String("a")}, nil
		}),
		workflow.ScriptNode("b", func(context.Context, workflow.Input) (workflow.Values, error) {
			bCalls.Add(1)
			if bOnce.CompareAndSwap(false, true) {
				wcancel()
				return nil, errors.New("被中断")
			}
			return workflow.Values{"v": workflow.String("b")}, nil
		}, workflow.WithDependsOn("a")),
	)
	weng := sharedWorkflowEngine(t, wstore, wg, &sharedRecorder{})
	wres, err := weng.Run(wctx, "shared-resume-1", nil)
	if err == nil {
		t.Fatalf("被打断的运行应报错")
	}
	if wres.Status != contract.StatusInterrupted {
		t.Fatalf("workflow 中断读面状态不对: %s", wres.Status)
	}
	wsnap, err := wstore.Load(ctx, "shared-resume-1")
	if err != nil {
		t.Fatalf("读 workflow 快照失败: %v", err)
	}
	if contract.IsTerminalStatus(wsnap.Status) {
		t.Fatalf("workflow 中断不得落终态（快照必须可续跑）: %s", wsnap.Status)
	}
	if len(wsnap.Done) != 1 || wsnap.Done[0] != "a" {
		t.Fatalf("workflow 中断点完成集不对: %v", wsnap.Done)
	}
	wseq := wsnap.Seq

	// 续跑：同存储 + 新执行器（模拟进程重启）。
	weng2 := sharedWorkflowEngine(t, wstore, wg, &sharedRecorder{})
	wres2, err := weng2.Run(ctx, "shared-resume-1", nil)
	if err != nil {
		t.Fatalf("workflow 续跑失败: %v", err)
	}
	if wres2.Status != contract.StatusSucceeded {
		t.Fatalf("workflow 续跑状态不对: %s", wres2.Status)
	}
	if aCalls.Load() != 1 {
		t.Fatalf("workflow 续跑把已完成节点重跑了（不是续跑）: a=%d", aCalls.Load())
	}
	wsnap2, err := wstore.Load(ctx, "shared-resume-1")
	if err != nil {
		t.Fatalf("读 workflow 续跑后快照失败: %v", err)
	}
	if wsnap2.Seq <= wseq {
		t.Fatalf("workflow 快照序号必须严格递增: %d -> %d", wseq, wsnap2.Seq)
	}

	// ── cluster 面 ──
	var applied atomic.Int32
	entered := make(chan struct{}, 1)
	cctx, ccancel := context.WithCancel(context.Background())
	cmodel := &sharedModel{
		errAt:   -1,
		blockAt: 1,
		entered: entered,
		script:  []chat.ChatResponse{sharedToolCall("call-1", "calc")},
	}
	cloop, cmem := sharedClusterFace(t, cmodel, []pipeline.Tool{sharedCalcTool(&applied)}, &sharedRecorder{})
	cerr := make(chan error, 1)
	go func() {
		_, err := cloop.Run(cctx, "shared-resume-2", "开始")
		cerr <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("cluster 面没有进入中断点")
	}
	ccancel()
	if err := <-cerr; err == nil {
		t.Fatalf("cluster 面被打断的运行应报错")
	}
	if applied.Load() != 1 {
		t.Fatalf("cluster 中断前工具应已施加一次: %d", applied.Load())
	}
	csnap, err := cmem.Checkpoints().Load(ctx, "shared-resume-2")
	if err != nil {
		t.Fatalf("读 cluster 快照失败: %v", err)
	}
	if contract.IsTerminalStatus(csnap.Status) {
		t.Fatalf("cluster 中断不得落终态（快照必须可续跑）: %s", csnap.Status)
	}
	cseq := csnap.Seq

	// 续跑：新执行器 + 同会话 ID（cluster/worker.go:518 的接管续跑同款）。
	resumeModel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{{Content: "续跑终答"}}}
	cloop2, err := sharedClusterFaceOn(t, cmem, resumeModel, []pipeline.Tool{sharedCalcTool(&applied)}, &sharedRecorder{})
	if err != nil {
		t.Fatalf("装配续跑执行器失败: %v", err)
	}
	cres2, err := cloop2.Run(ctx, "shared-resume-2", "继续")
	if err != nil {
		t.Fatalf("cluster 续跑失败: %v", err)
	}
	if cres2.Status != contract.StatusSucceeded {
		t.Fatalf("cluster 续跑状态不对: %s", cres2.Status)
	}
	csnap2, err := cmem.Checkpoints().Load(ctx, "shared-resume-2")
	if err != nil {
		t.Fatalf("读 cluster 续跑后快照失败: %v", err)
	}
	if csnap2.Seq <= cseq {
		t.Fatalf("cluster 快照序号必须严格递增: %d -> %d", cseq, csnap2.Seq)
	}
	// 续跑而不是从头：续跑那次模型请求里带着上一次的工具结果。
	sawToolResult := false
	for _, msg := range resumeModel.lastRequest().Messages {
		if msg.Role == chat.RoleTool {
			sawToolResult = true
		}
	}
	if !sawToolResult {
		t.Fatalf("cluster 续跑没有带上已落快照的历史（不是续跑）")
	}
}

// ── S3 取消（执行中断）──────────────────────────────────────────────────────

// TestSharedCancelLeavesWorkResumableOnBothFaces 取消共享面：执行被中断后，
// 两侧都**不落终态快照**——已做的工作保留、可续跑。
func TestSharedCancelLeavesWorkResumableOnBothFaces(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	wctx, wcancel := context.WithCancel(context.Background())
	var bOnce atomic.Bool
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("a")}, nil
		}),
		workflow.ScriptNode("b", func(context.Context, workflow.Input) (workflow.Values, error) {
			if bOnce.CompareAndSwap(false, true) {
				wcancel()
				return nil, errors.New("被中断")
			}
			return workflow.Values{"v": workflow.String("b")}, nil
		}, workflow.WithDependsOn("a")),
	), &sharedRecorder{})
	if _, err := weng.Run(wctx, "shared-cancel-1", nil); err == nil {
		t.Fatalf("workflow 被取消的运行应报错")
	}
	wsnap, err := wstore.Load(ctx, "shared-cancel-1")
	if err != nil {
		t.Fatalf("读 workflow 快照失败: %v", err)
	}
	if contract.IsTerminalStatus(wsnap.Status) {
		t.Fatalf("workflow 取消不得落终态: %s", wsnap.Status)
	}
	if wsnap.Status != contract.StatusRunning {
		t.Fatalf("workflow 取消后快照应保持 running（可续跑）: %s", wsnap.Status)
	}

	// ── cluster 面 ──
	var applied atomic.Int32
	entered := make(chan struct{}, 1)
	cctx, ccancel := context.WithCancel(context.Background())
	cmodel := &sharedModel{
		errAt:   -1,
		blockAt: 1,
		entered: entered,
		script:  []chat.ChatResponse{sharedToolCall("call-1", "calc")},
	}
	cloop, cmem := sharedClusterFace(t, cmodel, []pipeline.Tool{sharedCalcTool(&applied)}, &sharedRecorder{})
	cerr := make(chan error, 1)
	go func() {
		_, err := cloop.Run(cctx, "shared-cancel-2", "开始")
		cerr <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("cluster 面没有进入中断点")
	}
	ccancel()
	if err := <-cerr; err == nil {
		t.Fatalf("cluster 被取消的运行应报错")
	}
	csnap, err := cmem.Checkpoints().Load(ctx, "shared-cancel-2")
	if err != nil {
		t.Fatalf("读 cluster 快照失败: %v", err)
	}
	if contract.IsTerminalStatus(csnap.Status) {
		t.Fatalf("cluster 取消不得落终态: %s", csnap.Status)
	}
	if csnap.Status != contract.StatusRunning {
		t.Fatalf("cluster 取消后快照应保持 running（可续跑）: %s", csnap.Status)
	}
}

// ── S3b 分立：中断的读面与事件面 ───────────────────────────────────────────

// TestSharedCancelReadFaceDiverges 中断读面/事件面的**分立边界**：
//
//   - workflow 面：读面状态词是 interrupted，且**不出**终态事件；
//   - cluster 面：读面状态词是 failed，且**出** agent.session_status{failed}。
//
// 两侧「不落终态快照」的部分共享（S3 用例）；读面与事件面的差异是分立语义，
// 本用例把它钉住：任一侧改动 ⇒ 本用例红 ⇒ 文档的裁决必须同步改。
func TestSharedCancelReadFaceDiverges(t *testing.T) {
	// ── workflow 面 ──
	wctx, wcancel := context.WithCancel(context.Background())
	var bOnce atomic.Bool
	wrec := &sharedRecorder{}
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("a")}, nil
		}),
		workflow.ScriptNode("b", func(context.Context, workflow.Input) (workflow.Values, error) {
			if bOnce.CompareAndSwap(false, true) {
				wcancel()
				return nil, errors.New("被中断")
			}
			return workflow.Values{"v": workflow.String("b")}, nil
		}, workflow.WithDependsOn("a")),
	), wrec)
	wres, err := weng.Run(wctx, "shared-cancel-fd-1", nil)
	if err == nil {
		t.Fatalf("workflow 被取消的运行应报错")
	}
	if wres.Status != contract.StatusInterrupted {
		t.Fatalf("workflow 中断读面状态词应为 interrupted: %s", wres.Status)
	}
	if n := wrec.countOf(workflow.EventRunFinished); n != 0 {
		t.Fatalf("workflow 中断不应出终态事件: %d 条", n)
	}

	// ── cluster 面 ──
	var applied atomic.Int32
	entered := make(chan struct{}, 1)
	cctx, ccancel := context.WithCancel(context.Background())
	crec := &sharedRecorder{}
	cmodel := &sharedModel{
		errAt:   -1,
		blockAt: 1,
		entered: entered,
		script:  []chat.ChatResponse{sharedToolCall("call-1", "calc")},
	}
	cloop, _ := sharedClusterFace(t, cmodel, []pipeline.Tool{sharedCalcTool(&applied)}, crec)
	cerr := make(chan error, 1)
	go func() {
		_, err := cloop.Run(cctx, "shared-cancel-fd-2", "开始")
		cerr <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("cluster 面没有进入中断点")
	}
	ccancel()
	if err := <-cerr; err == nil {
		t.Fatalf("cluster 被取消的运行应报错")
	}
	if crec.countOf(agentloop.EventSessionState) == 0 {
		t.Fatalf("cluster 中断应出 agent.session_status 事件（分立边界）")
	}
}

// ── S3c 分立：会话级显式取消 ───────────────────────────────────────────────

// TestSharedSessionLevelCancelOnlyOnClusterFace 会话级显式取消（控制面
// cancel 信号）是**只有 cluster 面有**的能力：它落 cancelled 终态；
// workflow 面没有控制面取消入口——它的中断路径永远停在 running。
func TestSharedSessionLevelCancelOnlyOnClusterFace(t *testing.T) {
	ctx := context.Background()

	// ── cluster 面：控制面取消落 cancelled 终态 ──
	ctl := &sharedControl{
		after:  2,
		signal: agentloop.Signal{ID: "cmd-1", Type: agentloop.SignalCancel},
	}
	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{
		sharedToolCall("call-1", "calc"),
	}}
	mem := storage.NewMem()
	var applied atomic.Int32
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{sharedCalcTool(&applied)})
	if err != nil {
		t.Fatalf("建工具管线失败: %v", err)
	}
	cloop, err := agentloop.New(agentloop.Config{
		Model:   cmodel,
		Tools:   pipe,
		Store:   mem.Checkpoints(),
		Control: ctl,
	})
	if err != nil {
		t.Fatalf("装配回合循环失败: %v", err)
	}
	cres, err := cloop.Run(ctx, "shared-cancel-ctl", "开始")
	if err != nil {
		t.Fatalf("cluster 控制面取消应正常返回: %v", err)
	}
	if cres.Status != contract.StatusCancelled {
		t.Fatalf("cluster 控制面取消状态不对: %s", cres.Status)
	}
	csnap, err := mem.Checkpoints().Load(ctx, "shared-cancel-ctl")
	if err != nil {
		t.Fatalf("读 cluster 快照失败: %v", err)
	}
	if csnap.Status != contract.StatusCancelled {
		t.Fatalf("cluster 控制面取消应落 cancelled 终态快照: %s", csnap.Status)
	}
	if !contract.IsTerminalStatus(csnap.Status) {
		t.Fatalf("cluster 控制面取消应是终态: %s", csnap.Status)
	}

	// ── workflow 面：没有控制面取消入口 ──
	wctx, wcancel := context.WithCancel(context.Background())
	var bOnce atomic.Bool
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("a")}, nil
		}),
		workflow.ScriptNode("b", func(context.Context, workflow.Input) (workflow.Values, error) {
			if bOnce.CompareAndSwap(false, true) {
				wcancel()
				return nil, errors.New("被中断")
			}
			return workflow.Values{"v": workflow.String("b")}, nil
		}, workflow.WithDependsOn("a")),
	), &sharedRecorder{})
	if _, err := weng.Run(wctx, "shared-cancel-ctl-wf", nil); err == nil {
		t.Fatalf("workflow 被取消的运行应报错")
	}
	wsnap, err := wstore.Load(ctx, "shared-cancel-ctl-wf")
	if err != nil {
		t.Fatalf("读 workflow 快照失败: %v", err)
	}
	if wsnap.Status == contract.StatusCancelled {
		t.Fatalf("workflow 面没有控制面取消入口，不应出现 cancelled 终态")
	}
	if contract.IsTerminalStatus(wsnap.Status) {
		t.Fatalf("workflow 中断仍应保持非终态: %s", wsnap.Status)
	}
}

// ── S4 挂起与审批 ───────────────────────────────────────────────────────────

// TestSharedSuspensionApprovalSameAcrossFaces 挂起/审批共享面：两侧的挂起
// 都是**非终态**（waiting_approval ∈ contract 的 Open 类），都给出**精确
// 匹配才放行**的恢复锚点（token / callID），恢复后都落到同一终态口径。
func TestSharedSuspensionApprovalSameAcrossFaces(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	var decisions atomic.Int32
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.GateNode("approve", workflow.Gate{
			Prompt: "请审批",
			OnDecision: func(_ context.Context, _ workflow.Input, approved bool, _ []byte) (workflow.Values, error) {
				decisions.Add(1)
				if !approved {
					return nil, errors.New("人工拒绝")
				}
				return workflow.Values{"ok": workflow.Bool(true)}, nil
			},
		}),
	), &sharedRecorder{})
	wres, err := weng.Run(ctx, "shared-gate-1", nil)
	if err != nil {
		t.Fatalf("workflow 挂起不应是错误: %v", err)
	}
	if wres.Status != contract.StatusWaitingApproval {
		t.Fatalf("workflow 挂起状态不对: %s", wres.Status)
	}
	if contract.IsTerminalStatus(wres.Status) {
		t.Fatalf("workflow 挂起不得是终态: %s", wres.Status)
	}
	if wres.PendingToken == "" {
		t.Fatalf("workflow 挂起缺恢复锚点（token）")
	}
	wres2, err := weng.Resume(ctx, "shared-gate-1", wres.PendingToken, true, nil)
	if err != nil {
		t.Fatalf("workflow Resume 失败: %v", err)
	}
	if wres2.Status != contract.StatusSucceeded {
		t.Fatalf("workflow 恢复后状态不对: %s", wres2.Status)
	}
	if decisions.Load() != 1 {
		t.Fatalf("workflow 决策映射被调次数不对: %d", decisions.Load())
	}

	// ── cluster 面 ──
	var applied atomic.Int32
	gate := func(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
		return agentloop.ApprovalSuspend, nil
	}
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name:          "审批工具",
		NeedsApproval: true,
		Handler:       func(context.Context, []byte) (string, error) { applied.Add(1); return "ok", nil },
	}})
	if err != nil {
		t.Fatalf("建工具管线失败: %v", err)
	}
	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{
		sharedToolCall("call-1", "审批工具"),
		{Content: "审批后完成"},
	}}
	cloop, err := agentloop.New(agentloop.Config{
		Model:        cmodel,
		Tools:        pipe,
		Store:        mem.Checkpoints(),
		ApprovalGate: gate,
	})
	if err != nil {
		t.Fatalf("装配回合循环失败: %v", err)
	}
	cres, err := cloop.Run(ctx, "shared-approve-1", "执行")
	if err != nil {
		t.Fatalf("cluster 挂起不应是错误: %v", err)
	}
	if cres.Status != contract.StatusWaitingApproval {
		t.Fatalf("cluster 挂起状态不对: %s", cres.Status)
	}
	if contract.IsTerminalStatus(cres.Status) {
		t.Fatalf("cluster 挂起不得是终态: %s", cres.Status)
	}
	if cres.PendingCallID == "" {
		t.Fatalf("cluster 挂起缺恢复锚点（callID）")
	}
	cres2, err := cloop.Approve(ctx, "shared-approve-1", cres.PendingCallID, true)
	if err != nil {
		t.Fatalf("cluster Approve 失败: %v", err)
	}
	if cres2.Status != contract.StatusSucceeded {
		t.Fatalf("cluster 恢复后状态不对: %s", cres2.Status)
	}
	if applied.Load() != 1 {
		t.Fatalf("cluster 恢复后副作用应恰施加一次: %d", applied.Load())
	}
}

// ── S5 陈旧拒绝 ─────────────────────────────────────────────────────────────

// TestSharedStaleDecisionRejectedOnBothFaces 陈旧拒绝共享面：两侧的陈旧
// 决策锚点都 fail-closed——不落决策、不施加副作用、原挂起仍可恢复。
func TestSharedStaleDecisionRejectedOnBothFaces(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	var decisions atomic.Int32
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.GateNode("approve", workflow.Gate{
			OnDecision: func(context.Context, workflow.Input, bool, []byte) (workflow.Values, error) {
				decisions.Add(1)
				return workflow.Values{"ok": workflow.Bool(true)}, nil
			},
		}),
	), &sharedRecorder{})
	wres, err := weng.Run(ctx, "shared-stale-1", nil)
	if err != nil {
		t.Fatalf("workflow 挂起不应是错误: %v", err)
	}
	if _, err := weng.Resume(ctx, "shared-stale-1", "wrong-token", true, nil); !errors.Is(err, workflow.ErrStaleDecision) {
		t.Fatalf("workflow 陈旧令牌必须被拒（ErrStaleDecision）: %v", err)
	}
	if decisions.Load() != 0 {
		t.Fatalf("workflow 陈旧决策不得触达决策映射: %d", decisions.Load())
	}
	wstat, err := weng.Status(ctx, "shared-stale-1")
	if err != nil {
		t.Fatalf("读 workflow 状态失败: %v", err)
	}
	if wstat.Status != contract.StatusWaitingApproval {
		t.Fatalf("workflow 陈旧决策后仍应挂起: %s", wstat.Status)
	}
	// 原挂起仍可恢复（陈旧决策没有消费掉挂起）。
	if _, err := weng.Resume(ctx, "shared-stale-1", wres.PendingToken, true, nil); err != nil {
		t.Fatalf("workflow 正确令牌恢复失败: %v", err)
	}

	// ── cluster 面 ──
	var applied atomic.Int32
	gate := func(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
		return agentloop.ApprovalSuspend, nil
	}
	mem := storage.NewMem()
	pipe, err := pipeline.New(mem.Effects(), time.Minute, []pipeline.Tool{{
		Name:          "审批工具",
		NeedsApproval: true,
		Handler:       func(context.Context, []byte) (string, error) { applied.Add(1); return "ok", nil },
	}})
	if err != nil {
		t.Fatalf("建工具管线失败: %v", err)
	}
	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{
		sharedToolCall("call-1", "审批工具"),
		{Content: "审批后完成"},
	}}
	cloop, err := agentloop.New(agentloop.Config{
		Model:        cmodel,
		Tools:        pipe,
		Store:        mem.Checkpoints(),
		ApprovalGate: gate,
	})
	if err != nil {
		t.Fatalf("装配回合循环失败: %v", err)
	}
	cres, err := cloop.Run(ctx, "shared-stale-2", "执行")
	if err != nil {
		t.Fatalf("cluster 挂起不应是错误: %v", err)
	}
	// 陈旧 callID：fail-closed 拒绝落决策（cluster/approve.go:89 走同一条判据）。
	if _, err := cloop.Approve(ctx, "shared-stale-2", "wrong-call-id", true); err == nil {
		t.Fatalf("cluster 陈旧 callID 必须被拒")
	}
	if applied.Load() != 0 {
		t.Fatalf("cluster 陈旧决策不得施加副作用: %d", applied.Load())
	}
	// 原挂起仍可恢复。
	cres2, err := cloop.Approve(ctx, "shared-stale-2", cres.PendingCallID, true)
	if err != nil {
		t.Fatalf("cluster 正确 callID 恢复失败: %v", err)
	}
	if cres2.Status != contract.StatusSucceeded {
		t.Fatalf("cluster 恢复后状态不对: %s", cres2.Status)
	}
	if applied.Load() != 1 {
		t.Fatalf("cluster 恢复后副作用应恰施加一次: %d", applied.Load())
	}
}

// ── S6 事件读面 ─────────────────────────────────────────────────────────────

// TestSharedEventShapeCarriesRunIdentity 事件读面共享面：两侧的每个事件
// 载荷都带 run_id 身份键，收尾事件都带 status 且取自同一 contract 词表。
//
// 分立面：事件类型词表不共享（workflow_* 族 vs agent.* 族，ADR-0011 的既定
// 分立），cluster 另有一条 session.result 结果事件（本用例钉住它的载荷
// 形状：result 键 → JSON 字符串 → run_id/status/pending_call_id）。
func TestSharedEventShapeCarriesRunIdentity(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	wrec := &sharedRecorder{}
	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("only", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("ok")}, nil
		}),
	), wrec)
	if _, err := weng.Run(ctx, "shared-evt-1", nil); err != nil {
		t.Fatalf("workflow 面执行失败: %v", err)
	}
	wEvts := wrec.all()
	if len(wEvts) == 0 {
		t.Fatalf("workflow 面没有事件")
	}
	for _, ev := range wEvts {
		if got, _ := ev.Payload["run_id"].(string); got == "" {
			t.Fatalf("workflow 事件缺 run_id: type=%s payload=%v", ev.Type, ev.Payload)
		}
		if !strings.HasPrefix(ev.Type, "workflow_") {
			t.Fatalf("workflow 事件类型不在 workflow_* 族（分立边界）: %s", ev.Type)
		}
	}
	wLast := wEvts[len(wEvts)-1]
	if wLast.Type != workflow.EventRunFinished {
		t.Fatalf("workflow 收尾事件不对: %s", wLast.Type)
	}
	if got, _ := wLast.Payload["status"].(string); got != contract.StatusSucceeded {
		t.Fatalf("workflow 收尾事件状态不对: %q", got)
	}

	// ── cluster 面 ──
	crec := &sharedRecorder{}
	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{{Content: "终答"}}}
	cloop, _ := sharedClusterFace(t, cmodel, nil, crec)
	if _, err := cloop.Run(ctx, "shared-evt-2", "跑一下"); err != nil {
		t.Fatalf("cluster 面执行失败: %v", err)
	}
	cEvts := crec.all()
	if len(cEvts) == 0 {
		t.Fatalf("cluster 面没有事件")
	}
	for _, ev := range cEvts {
		if got, _ := ev.Payload["run_id"].(string); got == "" {
			t.Fatalf("cluster 事件缺 run_id: type=%s payload=%v", ev.Type, ev.Payload)
		}
		if !strings.HasPrefix(ev.Type, "agent.") {
			t.Fatalf("cluster 事件类型不在 agent.* 族（分立边界）: %s", ev.Type)
		}
	}
	cLast := cEvts[len(cEvts)-1]
	if cLast.Type != agentloop.EventSessionState {
		t.Fatalf("cluster 收尾事件不对: %s", cLast.Type)
	}
	if got, _ := cLast.Payload["status"].(string); got != contract.StatusSucceeded {
		t.Fatalf("cluster 收尾事件状态不对: %q", got)
	}

	// cluster 的结果事件载荷形状（cluster/cluster.go:668）：result 键 → JSON
	// 字符串 → run_id / status / pending_call_id。
	payload, err := encodeResult(&agentloop.Result{
		RunID:         "shared-evt-2",
		Status:        contract.StatusWaitingApproval,
		PendingCallID: "call-1",
	})
	if err != nil {
		t.Fatalf("编码 cluster 结果载荷失败: %v", err)
	}
	raw, ok := payload["result"].(string)
	if !ok || raw == "" {
		t.Fatalf("cluster 结果载荷形状不对: %v", payload)
	}
	for _, key := range []string{"run_id", "status", "pending_call_id"} {
		if !strings.Contains(raw, "\""+key+"\"") {
			t.Fatalf("cluster 结果载荷缺共享身份/状态键 %s: %s", key, raw)
		}
	}
}

// ── S7 分立：产物失效 ───────────────────────────────────────────────────────

// TestSharedArtifactInvalidationOnlyOnWorkflowFace 产物失效是**只有 workflow
// 面有**的语义（K-03 失效传播，投影 kernel 的 sop.Invalidate）：workflow
// 面有 Stale 读面且默认 fail-closed；cluster 面的执行引擎装配面上根本没有
// 产物接缝，因而没有对应读面。
func TestSharedArtifactInvalidationOnlyOnWorkflowFace(t *testing.T) {
	ctx := context.Background()

	// ── workflow 面 ──
	wstore := storage.NewMem().Checkpoints()
	g := mustSharedGraph(t,
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("a")}, nil
		}),
		workflow.ScriptNode("b", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("b")}, nil
		}, workflow.WithDependsOn("a")),
	)
	// 未接产物接缝 ⇒ 无可判据（workflow/artifact.go:40）。
	plain := sharedWorkflowEngine(t, wstore, g, &sharedRecorder{})
	if _, err := plain.Run(ctx, "shared-art-1", nil); err != nil {
		t.Fatalf("workflow 面执行失败: %v", err)
	}
	stale, err := plain.Stale(ctx, "shared-art-1")
	if err != nil {
		t.Fatalf("读 workflow 失效面失败: %v", err)
	}
	if len(stale) != 0 {
		t.Fatalf("未接产物接缝时不应有失效判据: %v", stale)
	}

	// 接了产物接缝但没有产物记录 ⇒ fail-closed（进重开集）。
	withBinder, err := workflow.New(workflow.Config{
		Store:     wstore,
		Emitter:   &sharedRecorder{},
		Artifacts: &sharedBinder{records: map[string]sop.StepRecord{}, current: map[string]artifact.Ref{}},
	}, g)
	if err != nil {
		t.Fatalf("装配 workflow 执行器失败: %v", err)
	}
	stale, err = withBinder.Stale(ctx, "shared-art-1")
	if err != nil {
		t.Fatalf("读 workflow 失效面失败: %v", err)
	}
	if len(stale) == 0 {
		t.Fatalf("无产物记录的已完成节点应 fail-closed 进重开集")
	}

	// ── cluster 面：装配面上没有产物接缝 ⇒ 没有对应读面 ──
	if hasArtifactField(reflect.TypeOf(agentloop.Config{})) {
		t.Fatalf("cluster 执行引擎的装配面出现了产物接缝字段（分立边界被改）")
	}
	if !hasArtifactField(reflect.TypeOf(workflow.Config{})) {
		t.Fatalf("workflow 装配面应有产物接缝字段（分立边界被改）")
	}
}

// hasArtifactField 报告结构体里有没有产物接缝字段（名字含 artifact）。
func hasArtifactField(t reflect.Type) bool {
	for i := 0; i < t.NumField(); i++ {
		if strings.Contains(strings.ToLower(t.Field(i).Name), "artifact") {
			return true
		}
	}
	return false
}

// ── S8 终态口径 ─────────────────────────────────────────────────────────────

// TestSharedTerminalStatusVocabulary 终态口径共享面：同一份输入形状，两侧
// 收口到**同一个状态词**，且该状态词在 contract 词表里同属终态类。
func TestSharedTerminalStatusVocabulary(t *testing.T) {
	ctx := context.Background()

	wstore := storage.NewMem().Checkpoints()
	weng := sharedWorkflowEngine(t, wstore, mustSharedGraph(t,
		workflow.ScriptNode("only", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("ok")}, nil
		}),
	), &sharedRecorder{})
	wres, err := weng.Run(ctx, "shared-term-1", nil)
	if err != nil {
		t.Fatalf("workflow 面执行失败: %v", err)
	}

	cmodel := &sharedModel{errAt: -1, blockAt: -1, script: []chat.ChatResponse{{Content: "终答"}}}
	cloop, _ := sharedClusterFace(t, cmodel, nil, &sharedRecorder{})
	cres, err := cloop.Run(ctx, "shared-term-2", "跑一下")
	if err != nil {
		t.Fatalf("cluster 面执行失败: %v", err)
	}

	if wres.Status != cres.Status {
		t.Fatalf("两侧终态口径不一致: workflow=%q cluster=%q", wres.Status, cres.Status)
	}
	if wres.Status != contract.StatusSucceeded {
		t.Fatalf("终态状态词不对: %q", wres.Status)
	}
	if contract.ClassifyStatus(wres.Status) != contract.StatusTerminal {
		t.Fatalf("终态应在 contract 词表里同属终态类: %q", wres.Status)
	}
	if contract.ClassifyStatus(cres.Status) != contract.StatusTerminal {
		t.Fatalf("终态应在 contract 词表里同属终态类: %q", cres.Status)
	}
}
