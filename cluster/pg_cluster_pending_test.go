package cluster_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件钉集群形态的一条只读契约（issue #235）：**Pending（读挂起态）不得
// 把用户消息写进会话历史、不得真调一轮模型**——竞争窗口下也不例外。
//
// 判据用「模型实际看到了什么」——空内容的用户消息会在这里显形。
//
// recordingModel（与 #233 的用例同包共用）见 pg_cluster_duplicate_input_test.go。

// TestPendingNeverAppendsUserInput Pending（读挂起态）是**只读**入口：
// 竞争窗口下也不得把用户消息写进会话历史、不得真调一轮模型（issue #235）。
//
// 现场：会话挂在等审批 ⇒ 另一个执行方（Approve）把会话推进出挂起态；此时
// 读挂起态的调用若走 Run("")（user 是**非 nil 指针**），挂起短路不再触发 ⇒
// **空串用户消息**被追加进历史并真调一轮模型——「只读」入口改写了会话。
//
// 判据：模型在任何一次调用里都**没见过空内容的用户消息**。
func TestPendingNeverAppendsUserInput(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()
	var applied atomic.Int64
	model := &recordingModel{failAt: -1, blockAt: -1, toolName: "审批工具"}

	c, err := cluster.New(ctx, cluster.Config{
		Model: model,
		Tools: []pipeline.Tool{{
			Name:          "审批工具",
			NeedsApproval: true,
			Handler: func(context.Context, []byte) (string, error) {
				applied.Add(1)
				return "ok", nil
			},
		}},
		ApprovalGate: func(context.Context, string, chat.ToolCall) (agentloop.Approval, error) {
			return agentloop.ApprovalSuspend, nil
		},
		Workers:      1,
		LeaseTTL:     5 * time.Second,
		PollInterval: 40 * time.Millisecond,
		WaitTimeout:  15 * time.Second,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 失败: %v", err)
	}

	const sessionID = "sess-pending-race"
	if err := c.Submit(ctx, sessionID, "读一下挂起态"); err != nil {
		t.Fatalf("投递失败: %v", err)
	}
	res, err := c.Wait(ctx, sessionID)
	if err != nil {
		t.Fatalf("等待挂起结果失败: %v", err)
	}
	if res.Status != agentloop.StatusAwaitingApproval || res.PendingCallID == "" {
		t.Fatalf("应挂在等审批态，got %+v", res)
	}
	callID := res.PendingCallID

	// 风暴：并发反复读挂起态（制造「Load 确认 waiting 之后、start 之前」
	// 的竞争窗口）；同时把会话推进出挂起态。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// 读失败（会话已被推进出挂起态）是预期内的，不判它：
				// 判据在「模型看到了什么」上。
				_, _ = c.Pending(ctx, sessionID)
			}
		}()
	}
	// 推进会话（审批落决策 ⇒ 会话离开挂起态）。竞争下它可能失败——
	// 失败不影响判据（判据看模型可见的消息面）。
	_, _ = c.Approve(ctx, sessionID, callID, true)
	close(stop)
	wg.Wait()

	if model.sawEmptyUserInput() {
		t.Fatal("Pending 是只读入口：竞争窗口下把空串用户消息写进了会话历史（模型看到了空用户输入）")
	}
}
