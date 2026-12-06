package runtime_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"
	"github.com/yi-nology/goagent-kernel/controlplane"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/control"
	"github.com/yi-nology/goagent-runtime/pipeline"
	"github.com/yi-nology/goagent-runtime/runtime"
	"github.com/yi-nology/goagent-runtime/storage"
)

// blockingTool 工具执行时发 started 并阻塞，给测试留出投递控制指令的窗口。
type blockingTool struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingTool() *blockingTool {
	return &blockingTool{started: make(chan struct{}), release: make(chan struct{})}
}

func (b *blockingTool) handler(ctx context.Context, _ []byte) (string, error) {
	b.once.Do(func() { close(b.started) })
	select {
	case <-b.release:
		return "ok", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func newControlledRuntime(t *testing.T, m chat.Model, tool *blockingTool) (*runtime.Runtime, *control.Controller) {
	t.Helper()
	ctrl, err := control.New(control.NewMemStore())
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}
	rt, err := runtime.NewEmbedded(runtime.Config{
		Model:      m,
		Tools:      []pipeline.Tool{{Name: "slow", Safe: true, Handler: tool.handler}},
		Controller: ctrl,
	})
	if err != nil {
		t.Fatalf("NewEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	return rt, ctrl
}

func openControlledSession(t *testing.T, rt *runtime.Runtime, ctrl *control.Controller, id string) *runtime.Session {
	t.Helper()
	sess, err := rt.NewSession(context.Background(), runtime.SessionOptions{ID: id})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if err := ctrl.Declare(context.Background(), id, controlplane.FullCommandSupport()); err != nil {
		t.Fatalf("Declare: %v", err)
	}
	return sess
}

// TestSessionPauseAndResume 运行中投递 Pause：工具执行完的安全点收敛为
// Paused；Resume 指令接受后从安全点快照继续，不追加用户消息。
func TestSessionPauseAndResume(t *testing.T) {
	tool := newBlockingTool()
	m := &recordingModel{script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "slow", Arguments: "{}"}}},
		{Content: "resumed-final"},
	}}
	rt, ctrl := newControlledRuntime(t, m, tool)
	sess := openControlledSession(t, rt, ctrl, "sess-pause")
	ctx := context.Background()

	type outcome struct {
		res *agentloop.Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := sess.Run(ctx, "开始")
		done <- outcome{res: res, err: err}
	}()
	<-tool.started

	dec, err := sess.Pause(ctx, "pause-1", 1, "operator", "test pause")
	if err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if !dec.Accepted() {
		t.Fatalf("Pause 未被接受: %+v", dec)
	}
	close(tool.release)

	out := <-done
	if out.err != nil {
		t.Fatalf("Run: %v", out.err)
	}
	if !out.res.Paused || out.res.Status != contract.StatusRunning || out.res.ControlCommandID != "pause-1" {
		t.Fatalf("暂停收敛结果不对: %+v", out.res)
	}
	if m.callCount() != 1 {
		t.Fatalf("暂停后不应再调模型: calls=%d", m.callCount())
	}

	// 暂停态再 Run 不追加输入、不调模型。
	res, err := sess.Run(ctx, "暂停期间的新输入")
	if err != nil {
		t.Fatalf("暂停态 Run: %v", err)
	}
	if !res.Paused || m.callCount() != 1 {
		t.Fatalf("暂停态 Run 应短路为 Paused: %+v calls=%d", res, m.callCount())
	}

	state, err := sess.ControlState(ctx)
	if err != nil {
		t.Fatalf("ControlState: %v", err)
	}
	dec, res, err = sess.Resume(ctx, "resume-1", state.Epoch, "operator", "test resume")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if !dec.Accepted() || res == nil || res.Final != "resumed-final" {
		t.Fatalf("Resume 结果不对: dec=%+v res=%+v", dec, res)
	}
	if m.callCount() != 2 {
		t.Fatalf("Resume 后模型调用数 = %d，want 2", m.callCount())
	}
}

// TestSessionCancelSealsFutureRuns 运行中 Cancel：安全点提交 cancelled；
// 之后的 Run 在 preflight 封口，不再调模型。
func TestSessionCancelSealsFutureRuns(t *testing.T) {
	tool := newBlockingTool()
	m := &recordingModel{script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "slow", Arguments: "{}"}}},
		{Content: "should-not-run"},
	}}
	rt, ctrl := newControlledRuntime(t, m, tool)
	sess := openControlledSession(t, rt, ctrl, "sess-cancel")
	ctx := context.Background()

	done := make(chan *agentloop.Result, 1)
	go func() {
		res, _ := sess.Run(ctx, "开始")
		done <- res
	}()
	<-tool.started
	if _, err := sess.Cancel(ctx, "cancel-1", 1, "operator", "test cancel"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	close(tool.release)

	res := <-done
	if res == nil || res.Status != contract.StatusCancelled || res.ControlCommandID != "cancel-1" {
		t.Fatalf("取消收敛结果不对: %+v", res)
	}
	// 新 Run 封口。
	res, err := sess.Run(ctx, "取消后的新输入")
	if err != nil {
		t.Fatalf("取消后 Run: %v", err)
	}
	if res.Status != contract.StatusCancelled {
		t.Fatalf("取消后新 Run 应 cancelled: %+v", res)
	}
	if m.callCount() != 1 {
		t.Fatalf("取消后不应再调模型: calls=%d", m.callCount())
	}
}

// TestSessionSteerAndQueueAtSafePoint Steer/Queue 在安全点注入，顺序保留。
func TestSessionSteerAndQueueAtSafePoint(t *testing.T) {
	tool := newBlockingTool()
	m := &recordingModel{script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "slow", Arguments: "{}"}}},
		{Content: "steered-final"},
	}}
	rt, ctrl := newControlledRuntime(t, m, tool)
	sess := openControlledSession(t, rt, ctrl, "sess-steer")
	ctx := context.Background()

	done := make(chan *agentloop.Result, 1)
	go func() {
		res, _ := sess.Run(ctx, "开始")
		done <- res
	}()
	<-tool.started
	if _, err := sess.Steer(ctx, "steer-1", "立即看左边", 1, "operator", "steer"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	if _, err := sess.Enqueue(ctx, "queue-1", "排队看右边", 2, "operator", "queue"); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	close(tool.release)
	res := <-done
	if res == nil || res.Status != contract.StatusSucceeded || res.Final != "steered-final" {
		t.Fatalf("Steer 后结果不对: %+v", res)
	}

	m.mu.Lock()
	reqs := append([]chat.ChatRequest(nil), m.reqs...)
	m.mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("模型调用数 = %d，want 2", len(reqs))
	}
	var injected []string
	for _, msg := range reqs[1].Messages {
		if msg.Role == chat.RoleUser && (msg.Content == "立即看左边" || msg.Content == "排队看右边") {
			injected = append(injected, msg.Content)
		}
	}
	if len(injected) != 2 || injected[0] != "立即看左边" || injected[1] != "排队看右边" {
		t.Fatalf("Steer/Queue 注入顺序不对: %v", injected)
	}
}

// TestSessionControlRequiresController 未装配控制面时控制入口明确拒绝。
func TestSessionControlRequiresController(t *testing.T) {
	rt, err := runtime.NewEmbedded(runtime.Config{Model: &recordingModel{}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()
	sess, err := rt.NewSession(context.Background(), runtime.SessionOptions{ID: "sess-no-control"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Pause(context.Background(), "p", 1, "op", "basis"); !errors.Is(err, control.ErrNotConfigured) {
		t.Fatalf("未装配控制面应 ErrNotConfigured: %v", err)
	}
	if _, err := sess.ControlState(context.Background()); !errors.Is(err, control.ErrNotConfigured) {
		t.Fatalf("未装配控制面 ControlState 应 ErrNotConfigured: %v", err)
	}
}

// TestSessionPauseResumeAcrossProcessRestart 暂停事实与恢复点都持久化：
// 新 Runtime（同一存储 Provider）+ 新 Controller（同一 FileStore）能接着
// Resume，不重复追加用户输入。
func TestSessionPauseResumeAcrossProcessRestart(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMem()
	ctrlPath := filepath.Join(t.TempDir(), "control.json")
	tool := newBlockingTool()

	fs1, err := control.OpenFile(ctrlPath)
	if err != nil {
		t.Fatal(err)
	}
	ctrl1, err := control.New(fs1)
	if err != nil {
		t.Fatal(err)
	}
	m1 := &recordingModel{script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "slow", Arguments: "{}"}}},
	}}
	rt1, err := runtime.NewEmbedded(runtime.Config{
		Model:      m1,
		Tools:      []pipeline.Tool{{Name: "slow", Safe: true, Handler: tool.handler}},
		Controller: ctrl1,
	}, runtime.WithStorage(mem))
	if err != nil {
		t.Fatal(err)
	}
	sess1, err := rt1.NewSession(ctx, runtime.SessionOptions{ID: "sess-restart"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ctrl1.Declare(ctx, "sess-restart", controlplane.FullCommandSupport()); err != nil {
		t.Fatal(err)
	}
	done := make(chan *agentloop.Result, 1)
	go func() {
		res, _ := sess1.Run(ctx, "开始")
		done <- res
	}()
	<-tool.started
	if _, err := sess1.Pause(ctx, "pause-1", 1, "operator", "pause before restart"); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	close(tool.release)
	res := <-done
	if res == nil || !res.Paused {
		t.Fatalf("暂停未收敛: %+v", res)
	}
	if err := rt1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 新进程：新 Controller 从文件恢复暂停/代次；新 Runtime 从同一存储恢复快照。
	fs2, err := control.OpenFile(ctrlPath)
	if err != nil {
		t.Fatal(err)
	}
	ctrl2, err := control.New(fs2)
	if err != nil {
		t.Fatal(err)
	}
	m2 := &recordingModel{script: []chat.ChatResponse{{Content: "resumed-after-restart"}}}
	rt2, err := runtime.NewEmbedded(runtime.Config{
		Model:      m2,
		Tools:      []pipeline.Tool{{Name: "slow", Safe: true, Handler: tool.handler}},
		Controller: ctrl2,
	}, runtime.WithStorage(mem))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt2.Close() }()
	sess2, err := rt2.NewSession(ctx, runtime.SessionOptions{ID: "sess-restart"})
	if err != nil {
		t.Fatal(err)
	}
	state, err := sess2.ControlState(ctx)
	if err != nil {
		t.Fatalf("ControlState: %v", err)
	}
	if !state.Paused || state.Epoch != 2 {
		t.Fatalf("重启后暂停状态未恢复: %+v", state)
	}
	dec, res, err := sess2.Resume(ctx, "resume-1", state.Epoch, "operator", "resume after restart")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if !dec.Accepted() || res == nil || res.Final != "resumed-after-restart" {
		t.Fatalf("重启后 Resume 结果不对: dec=%+v res=%+v", dec, res)
	}
}
