package llmchat

import (
	"context"
	"strings"
	"testing"

	"github.com/cloudwego/eino/schema"

	"github.com/yi-nology/goagent-runtime/chat"
)

// 本文件是「流式工具片段的 index 分配面」的判据面（issue #129）。
//
// 归并键只有 index（chat.DeltaAggregator 严格按 f.Index 归组，Index<0 的
// 片段被丢弃），所以片段的 index 必须由适配层分对。旧实现拿指针当 map 键
//（&msg.ToolCalls[i] 每次 Recv 都是新分配 ⇒ 恒不命中），于是 Index==nil 的
// 兜底给每片发一个递增新 index ⇒ 一个逻辑调用被拆成 N 个残缺片段。

// sendTool 把若干工具片段送进流（逐条一个消息，模拟供应商分片）。
func sendTool(sw *schema.StreamWriter[*schema.Message], calls ...schema.ToolCall) {
	_ = sw.Send(&schema.Message{Role: schema.Assistant, ToolCalls: calls}, nil)
}

// TestStreamToolCallNoIndexGroupsByID 适配器不填 Index 时按调用身份归组：
// 同 ID 的多片必须归成**一次**完整调用（参数拼全、ID/Name 不丢）。
func TestStreamToolCallNoIndexGroupsByID(t *testing.T) {
	base := &fakeBase{streamFunc: func() *schema.StreamReader[*schema.Message] {
		sr, sw := schema.Pipe[*schema.Message](8)
		go func() {
			defer sw.Close()
			sendTool(sw, schema.ToolCall{
				ID: "call-1", Function: schema.FunctionCall{Name: "查库存", Arguments: `{"sku"`},
			})
			sendTool(sw, schema.ToolCall{
				ID: "call-1", Function: schema.FunctionCall{Arguments: `:"A"}`},
			})
		}()
		return sr
	}}
	m := newTestModel(t, base)

	resp, err := m.Chat(context.Background(), chat.ChatRequest{
		Messages: []chat.Message{{Role: chat.RoleUser, Content: "查库存"}},
		OnDelta:  func(chat.Delta) {},
	})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if len(resp.ToolCalls) != 1 {
		t.Fatalf("同 ID 的片段必须归成一次调用，got %d 次: %+v", len(resp.ToolCalls), resp.ToolCalls)
	}
	got := resp.ToolCalls[0]
	if got.ID != "call-1" || got.Name != "查库存" || got.Arguments != `{"sku":"A"}` {
		t.Fatalf("归并结果不对（碎片化会让参数拼不全）: %+v", got)
	}
}

// TestStreamToolCallNoIndexDistinctIDs 两次不同的调用（不同 ID、无 Index）
// 必须归成两次调用，且参数不得互串。
func TestStreamToolCallNoIndexDistinctIDs(t *testing.T) {
	base := &fakeBase{streamFunc: func() *schema.StreamReader[*schema.Message] {
		sr, sw := schema.Pipe[*schema.Message](8)
		go func() {
			defer sw.Close()
			sendTool(sw, schema.ToolCall{
				ID: "call-1", Function: schema.FunctionCall{Name: "查库存", Arguments: `{"sku"`},
			})
			sendTool(sw, schema.ToolCall{
				ID: "call-2", Function: schema.FunctionCall{Name: "查价格", Arguments: `{"sku"`},
			})
			sendTool(sw, schema.ToolCall{ID: "call-2", Function: schema.FunctionCall{Arguments: `:"A"}`}})
		}()
		return sr
	}}
	m := newTestModel(t, base)

	resp, err := m.Chat(context.Background(), chat.ChatRequest{
		Messages: []chat.Message{{Role: chat.RoleUser, Content: "查"}},
		OnDelta:  func(chat.Delta) {},
	})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if len(resp.ToolCalls) != 2 {
		t.Fatalf("两个不同 ID 的调用必须归成两次，got %d: %+v", len(resp.ToolCalls), resp.ToolCalls)
	}
	if resp.ToolCalls[0].ID != "call-1" || resp.ToolCalls[0].Arguments != `{"sku"` {
		t.Fatalf("第一次调用被串了参数: %+v", resp.ToolCalls[0])
	}
	if resp.ToolCalls[1].ID != "call-2" || resp.ToolCalls[1].Arguments != `{"sku":"A"}` {
		t.Fatalf("第二次调用被串了参数: %+v", resp.ToolCalls[1])
	}
}

// TestStreamToolCallIndexOnlyOnFirstFragment 有的适配器只在**首片**填 Index、
// 后续片只带 ID ⇒ 后续片必须归回同一次调用（不得另起新 index）。
func TestStreamToolCallIndexOnlyOnFirstFragment(t *testing.T) {
	base := &fakeBase{streamFunc: func() *schema.StreamReader[*schema.Message] {
		sr, sw := schema.Pipe[*schema.Message](8)
		go func() {
			defer sw.Close()
			// 刻意用非 0 的显式 index（=1）：旧实现的兜底计数器从 0 起，
			// 后续片会被分到 index 0 ⇒ 一次调用被拆成两次。
			idx := 1
			sendTool(sw, schema.ToolCall{
				Index: &idx, ID: "call-1",
				Function: schema.FunctionCall{Name: "查库存", Arguments: `{"sku"`},
			})
			sendTool(sw, schema.ToolCall{
				ID: "call-1", Function: schema.FunctionCall{Arguments: `:"A"}`},
			})
		}()
		return sr
	}}
	m := newTestModel(t, base)

	resp, err := m.Chat(context.Background(), chat.ChatRequest{
		Messages: []chat.Message{{Role: chat.RoleUser, Content: "查库存"}},
		OnDelta:  func(chat.Delta) {},
	})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if len(resp.ToolCalls) != 1 {
		t.Fatalf("同一次调用不得被拆开，got %d: %+v", len(resp.ToolCalls), resp.ToolCalls)
	}
	if resp.ToolCalls[0].Arguments != `{"sku":"A"}` {
		t.Fatalf("参数未拼全: %+v", resp.ToolCalls[0])
	}
}

// TestStreamToolCallNoIndexNoIDIsError 既没 Index 又没 ID ⇒ 片段归属不可判定
// ⇒ 显式报错（fail-fast），绝不静默碎片化。
func TestStreamToolCallNoIndexNoIDIsError(t *testing.T) {
	base := &fakeBase{streamFunc: func() *schema.StreamReader[*schema.Message] {
		sr, sw := schema.Pipe[*schema.Message](8)
		go func() {
			defer sw.Close()
			sendTool(sw, schema.ToolCall{
				Function: schema.FunctionCall{Name: "查库存", Arguments: `{"sku":"A"}`},
			})
		}()
		return sr
	}}
	m := newTestModel(t, base)

	_, err := m.Chat(context.Background(), chat.ChatRequest{
		Messages: []chat.Message{{Role: chat.RoleUser, Content: "查库存"}},
		OnDelta:  func(chat.Delta) {},
	})
	if err == nil {
		t.Fatal("既无 Index 又无 ID 的工具片段必须显式报错（不得静默碎片化）")
	}
	if !strings.Contains(err.Error(), "Index") {
		t.Fatalf("报错须点明缺 Index/ID，got %v", err)
	}
}
