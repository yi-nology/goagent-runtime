package convert

import (
	"strings"
	"testing"

	"github.com/cloudwego/eino/schema"

	"github.com/yi-nology/goagent-runtime/chat"
)

func TestToEinoMessages(t *testing.T) {
	tests := []struct {
		name    string
		in      []chat.Message
		wantErr bool
		roles   []string
	}{
		{name: "空输入", in: nil, roles: []string{}},
		{name: "四种 role 逐值映射", in: []chat.Message{
			{Role: chat.RoleSystem, Content: "sys"},
			{Role: chat.RoleUser, Content: "usr"},
			{Role: chat.RoleAssistant, Content: "ast"},
			{Role: chat.RoleTool, Content: "tool-out", ToolCallID: "call-1"},
		}, roles: []string{chat.RoleSystem, chat.RoleUser, chat.RoleAssistant, chat.RoleTool}},
		{name: "未知 role 显式报错", in: []chat.Message{{Role: "boss", Content: "x"}}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := ToEinoMessages(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("未知 role 应当报错，实际无错")
				}
				if !strings.Contains(err.Error(), "拒绝猜测") {
					t.Fatalf("错误信息未说明「拒绝猜测」：%v", err)
				}
				if out != nil {
					t.Fatalf("出错时不应返回半截结果：%v", out)
				}
				return
			}
			if err != nil {
				t.Fatalf("不应报错：%v", err)
			}
			if len(out) != len(tt.roles) {
				t.Fatalf("条数：got %d want %d", len(out), len(tt.roles))
			}
			for i, r := range tt.roles {
				if string(out[i].Role) != r {
					t.Errorf("第 %d 条 role：got %q want %q", i, string(out[i].Role), r)
				}
			}
		})
	}
}

func TestToEinoToolCalls(t *testing.T) {
	tests := []struct {
		name    string
		in      []chat.ToolCall
		wantNil bool
	}{
		{name: "空输入返回 nil", in: nil, wantNil: true},
		{name: "空切片返回 nil", in: []chat.ToolCall{}, wantNil: true},
		{name: "有调用时逐字段映射", in: []chat.ToolCall{{ID: "c1", Name: "search", Arguments: "{}"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ToEinoToolCalls(tt.in)
			if tt.wantNil {
				if got != nil {
					t.Fatalf("应返回 nil，实际 %v", got)
				}
				return
			}
			if len(got) != len(tt.in) {
				t.Fatalf("条数：got %d want %d", len(got), len(tt.in))
			}
			if got[0].ID != "c1" || got[0].Function.Name != "search" || got[0].Function.Arguments != "{}" {
				t.Fatalf("字段映射不对：%+v", got[0])
			}
		})
	}
}

func TestFromEinoMessage(t *testing.T) {
	tests := []struct {
		name      string
		in        *schema.Message
		wantTools int
	}{
		{name: "无工具调用", in: schema.AssistantMessage("hello", nil), wantTools: 0},
		{name: "带工具调用回映射", in: schema.AssistantMessage("hi", []schema.ToolCall{
			{ID: "c1", Function: schema.FunctionCall{Name: "search", Arguments: "{}"}},
		}), wantTools: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FromEinoMessage(tt.in)
			if got.Content != tt.in.Content {
				t.Errorf("内容：got %q want %q", got.Content, tt.in.Content)
			}
			if len(got.ToolCalls) != tt.wantTools {
				t.Fatalf("工具调用条数：got %d want %d", len(got.ToolCalls), tt.wantTools)
			}
			if tt.wantTools == 1 {
				if got.ToolCalls[0].ID != "c1" || got.ToolCalls[0].Name != "search" {
					t.Fatalf("回映射不对：%+v", got.ToolCalls[0])
				}
			}
		})
	}
}

func TestToEinoTools(t *testing.T) {
	tests := []struct {
		name       string
		in         []chat.ToolSpec
		wantErr    bool
		wantCount  int
		wantSchema bool
	}{
		{name: "空输入", in: nil, wantCount: 0},
		{name: "Parameters 空串不声明参数模式", in: []chat.ToolSpec{{Name: "t", Description: "d"}}, wantCount: 1},
		{name: "合法 JSON Schema", in: []chat.ToolSpec{{
			Name: "t", Description: "d",
			Parameters: `{"type":"object","properties":{"q":{"type":"string"}}}`,
		}}, wantCount: 1, wantSchema: true},
		{name: "非法 JSON Schema 报错", in: []chat.ToolSpec{{Name: "t", Parameters: "{"}}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ToEinoTools(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("非法 Parameters 应当报错")
				}
				if !strings.Contains(err.Error(), "JSON Schema") {
					t.Fatalf("错误信息未点名 JSON Schema：%v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("不应报错：%v", err)
			}
			if len(got) != tt.wantCount {
				t.Fatalf("条数：got %d want %d", len(got), tt.wantCount)
			}
			if tt.wantCount == 0 {
				return
			}
			if got[0].Name != "t" || got[0].Desc != "d" {
				t.Fatalf("基本字段不对：%+v", got[0])
			}
			if tt.wantSchema && got[0].ParamsOneOf == nil {
				t.Fatalf("合法 JSON Schema 应当生成参数模式")
			}
			if !tt.wantSchema && got[0].ParamsOneOf != nil {
				t.Fatalf("Parameters 空串不应生成参数模式")
			}
		})
	}
}
