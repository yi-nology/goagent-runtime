package cluster_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yi-nology/goagent-kernel/invocation"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件是三缝接线的验收（真 PostgreSQL）：
//
//   - #61 DeltaSink：流式增量交宿主通道（cluster worker 此前丢弃增量）；
//   - #62 Journal：worker loop 落账本，崩溃窗口按账本同 callID 续跑；
//   - #63 TaskIdentity→Tenant→GateIdentity：请求身份随任务跨副本，
//     闸在 worker 侧读到与单机同源的身份面。
//
// 一个用例覆盖三缝（同一轮执行里全部可断言）；无 DSN 显式 skip。

// wiringTenantKey ctx 里携带 Tenant 的测试键。
type wiringTenantKey struct{}

// deltaModel 会调 OnDelta 的合成模型：首轮给工具（过闸），历史含工具
// 结果后给终答；每轮都推两片文本增量。
type deltaModel struct {
	mu    sync.Mutex
	calls int
}

func (m *deltaModel) Chat(_ context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	if req.OnDelta != nil {
		req.OnDelta(chat.Delta{Kind: chat.DeltaKindText, Text: "片A"})
		req.OnDelta(chat.Delta{Kind: chat.DeltaKindText, Text: "片B"})
	}
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleTool {
			return chat.ChatResponse{Content: "完成"}, nil
		}
	}
	// ID 留空 ⇒ agentloop 铸造（crypto/rand），顺带钉住铸造路径。
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{Name: "计数器", Arguments: "{}"}}}, nil
}

// TestClusterWiringDeltaSinkJournalIdentity 三缝端到端接线验收。
func TestClusterWiringDeltaSinkJournalIdentity(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	var mu sync.Mutex
	var gotDeltas []string
	tenants := make(chan string, 8)

	c, err := cluster.New(ctx, cluster.Config{
		Model: &deltaModel{},
		Tools: []pipeline.Tool{{
			Name:          "计数器",
			NeedsApproval: true, // 每次调用先过闸 ⇒ 闸必被调用
			Handler: func(context.Context, []byte) (string, error) {
				applied.Add(1)
				return "ok", nil
			},
		}},
		Workers: 2,
		Schema:  schema,
		// #61：增量交宿主通道。
		DeltaSink: func(_ context.Context, _ string, payload map[string]any) {
			if payload["kind"] == "text" {
				if s, ok := payload["text"].(string); ok {
					mu.Lock()
					gotDeltas = append(gotDeltas, s)
					mu.Unlock()
				}
			}
		},
		// #63：投递时把身份编码进 Tenant。
		TaskIdentity: func(_ context.Context, _, _ string) string { return "role=admin" },
		// #63：执行前从 Tenant 恢复进 ctx。
		GateIdentity: func(c context.Context, task taskboard.Task) context.Context {
			return context.WithValue(c, wiringTenantKey{}, task.Tenant)
		},
		// 闸：读注入的身份；读到才放行（读不到返回 deny ⇒ 工具不执行 ⇒ 断言红）。
		ApprovalGate: func(c context.Context, _ string, _ chat.ToolCall) (agentloop.Approval, error) {
			v, _ := c.Value(wiringTenantKey{}).(string)
			select {
			case tenants <- v:
			default:
			}
			if v != "role=admin" {
				return agentloop.ApprovalDeny, nil
			}
			return agentloop.ApprovalApprove, nil
		},
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 池失败: %v", err)
	}

	res, err := c.Run(ctx, "sess-wiring", "数一下")
	if err != nil {
		t.Fatalf("cluster.Run 失败: %v", err)
	}
	if res.Status != "succeeded" {
		t.Fatalf("状态不对：got=%q want=succeeded", res.Status)
	}
	if got := applied.Load(); got != 1 {
		t.Fatalf("工具施加次数不对：got=%d want=1（闸若没读到身份会 deny ⇒ 0）", got)
	}

	// #63：闸在 worker 侧读到了随任务携带的身份。
	select {
	case v := <-tenants:
		if v != "role=admin" {
			t.Fatalf("闸读到的 Tenant 不对：got=%q want=role=admin", v)
		}
	default:
		t.Fatalf("闸未被调用（NeedsApproval 工具必过闸）")
	}

	// #61：DeltaSink 收到文本增量（两轮 × 两片）。
	mu.Lock()
	n := len(gotDeltas)
	first := ""
	if n > 0 {
		first = gotDeltas[0]
	}
	mu.Unlock()
	if n < 2 {
		t.Fatalf("DeltaSink 应收到至少 2 片文本增量，got=%d", n)
	}
	if first != "片A" {
		t.Fatalf("首片增量不对：got=%q want=片A", first)
	}

	// #62：worker loop 落了账本（同 schema 直查 pgstore）。
	pcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("解析 DSN 失败: %v", err)
	}
	if pcfg.ConnConfig.RuntimeParams == nil {
		pcfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	pcfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer pool.Close()
	entries, err := pgstore.NewStore(pool).Journal().List(ctx, "sess-wiring")
	if err != nil {
		t.Fatalf("读账本失败: %v", err)
	}
	var recorded bool
	for _, e := range entries {
		if e.State == invocation.StateResultRecorded {
			recorded = true
			break
		}
	}
	if !recorded {
		t.Fatalf("账本应有 result_recorded 行（worker loop Journal 接线），实得 %d 条", len(entries))
	}
}
