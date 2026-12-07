package workflow

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/contract"
)

type fakeGateWorkspace struct {
	suspends   atomic.Int32
	reattaches atomic.Int32
	suspendErr error
	reatachErr error
}

func (f *fakeGateWorkspace) Suspend(context.Context, string, string) error {
	f.suspends.Add(1)
	return f.suspendErr
}

func (f *fakeGateWorkspace) Reattach(context.Context, string, string) error {
	f.reattaches.Add(1)
	return f.reatachErr
}

func gateGraph(t *testing.T) *Graph {
	t.Helper()
	return mustGraph(t,
		ScriptNode("prep", func(context.Context, Input) (Values, error) {
			return Values{"x": String("prepared")}, nil
		}),
		GateNode("approve", Gate{
			Prompt: "请审批",
			OnDecision: func(context.Context, Input, bool, []byte) (Values, error) {
				return Values{"decided": String("ok")}, nil
			},
		}, WithInputs(map[string]Binding{"x": Bind("prep", "x")})),
		ScriptNode("after", func(_ context.Context, in Input) (Values, error) {
			return Values{"final": String("done")}, nil
		}, WithInputs(map[string]Binding{"decided": Bind("approve", "decided")})),
	)
}

func TestGateWorkspaceSuspendAndReattach(t *testing.T) {
	store := newMemStore(t)
	ws := &fakeGateWorkspace{}
	eng, err := New(Config{Store: store, GateWorkspace: ws}, gateGraph(t))
	if err != nil {
		t.Fatalf("装配执行器失败：%v", err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "ws-1", nil)
	if err != nil {
		t.Fatalf("挂起不应是错误：%v", err)
	}
	if res.Status != contract.StatusWaitingApproval || ws.suspends.Load() != 1 {
		t.Fatalf("挂起应释放工作区一次：status=%s suspends=%d", res.Status, ws.suspends.Load())
	}
	if _, err := eng.Resume(ctx, "ws-1", "wrong", true, nil); !errors.Is(err, ErrStaleDecision) {
		t.Fatalf("陈旧令牌应被拒：%v", err)
	}
	if ws.reattaches.Load() != 0 {
		t.Fatal("令牌校验失败时不应重建工作区")
	}
	if _, err := eng.Resume(ctx, "ws-1", res.PendingToken, true, []byte("ok")); err != nil {
		t.Fatalf("Resume 失败：%v", err)
	}
	if ws.reattaches.Load() != 1 {
		t.Fatalf("决策落地前应重建工作区一次：%d", ws.reattaches.Load())
	}
}

func TestGateWorkspaceReattachFailureBlocksDecision(t *testing.T) {
	store := newMemStore(t)
	ws := &fakeGateWorkspace{reatachErr: errors.New("workspace unavailable")}
	eng, err := New(Config{Store: store, GateWorkspace: ws}, gateGraph(t))
	if err != nil {
		t.Fatalf("装配执行器失败：%v", err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "ws-2", nil)
	if err != nil {
		t.Fatalf("挂起不应是错误：%v", err)
	}
	if _, err := eng.Resume(ctx, "ws-2", res.PendingToken, true, nil); err == nil {
		t.Fatal("工作区重建失败时决策应被拒")
	}
	// 决策未消费：清掉故障后用同一令牌重试成功。
	ws.reatachErr = nil
	if _, err := eng.Resume(ctx, "ws-2", res.PendingToken, true, nil); err != nil {
		t.Fatalf("故障清除后应可重试：%v", err)
	}
}

func TestGateWorkspaceSuspendFailureIsVisible(t *testing.T) {
	store := newMemStore(t)
	ws := &fakeGateWorkspace{suspendErr: errors.New("snapshot failed")}
	eng, err := New(Config{Store: store, GateWorkspace: ws}, gateGraph(t))
	if err != nil {
		t.Fatalf("装配执行器失败：%v", err)
	}
	ctx := context.Background()
	res, err := eng.Run(ctx, "ws-3", nil)
	if err == nil {
		t.Fatal("工作区释放失败应可见")
	}
	if res.Status != contract.StatusWaitingApproval {
		t.Fatalf("快照仍是挂起态：%s", res.Status)
	}
	if _, err := eng.Resume(ctx, "ws-3", res.PendingToken, true, nil); err != nil {
		t.Fatalf("释放失败后仍应能审批恢复：%v", err)
	}
}
