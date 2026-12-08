// Package convert 提供 eino↔chat 的**纯形状映射**（消息 / 工具规格 / 工具调用）。
//
// 为什么独立成包（#60）：llmchat 与宿主各自的 eino→chat 适配器**各持一份**转换实现
// ⇒ 上游修了自己那份、宿主那份不会跟着变 ⇒ 必然漂移（本仓与 guardx/ticket 的既有教训同款）。
// 转换函数是纯形状映射（不含模型调用编排）⇒ 天然可共享 ⇒ 漂移面收敛为一份。
//
// 边界（刻意不做的事）：本包**不含**模型调用、per-call Option 透传、降级/故障转移语义
// ——那些留在各自适配器里（宿主保留自己的调用编排，只换转换底座）。
//
// 位置纪律：本包在 bridge 嵌套模块内（LLM SDK 边只出现在 bridge 内，主 module 的
// 「模型接缝只有 chat.Model、生产代码零 LLM SDK import」声明面不变，ADR-0003）。
//
// 生命周期: Experimental（v0.10.1 定级基线；ADR-004 波次接入 api-lifecycle 清单）
package convert

import (
	"encoding/json"

	"github.com/cloudwego/eino/schema"
	ejsonschema "github.com/eino-contrib/jsonschema"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-runtime/chat"
)

// ToEinoMessages chat.Message → eino schema.Message。
// role 词表按 chat 包常量逐值映射；未知 role 显式报错（不猜 = 不静默降级）。
func ToEinoMessages(msgs []chat.Message) ([]*schema.Message, error) {
	out := make([]*schema.Message, 0, len(msgs))
	for _, m := range msgs {
		switch m.Role {
		case chat.RoleSystem:
			out = append(out, schema.SystemMessage(m.Content))
		case chat.RoleUser:
			out = append(out, schema.UserMessage(m.Content))
		case chat.RoleAssistant:
			out = append(out, schema.AssistantMessage(m.Content, ToEinoToolCalls(m.ToolCalls)))
		case chat.RoleTool:
			out = append(out, schema.ToolMessage(m.Content, m.ToolCallID))
		default:
			return nil, errors.Newf("convert: 未知 role %q（chat 词表外，拒绝猜测）", m.Role)
		}
	}
	return out, nil
}

// ToEinoToolCalls chat.ToolCall → eino schema.ToolCall（空输入 ⇒ nil）。
func ToEinoToolCalls(tcs []chat.ToolCall) []schema.ToolCall {
	if len(tcs) == 0 {
		return nil
	}
	out := make([]schema.ToolCall, 0, len(tcs))
	for _, tc := range tcs {
		out = append(out, schema.ToolCall{
			ID:       tc.ID,
			Function: schema.FunctionCall{Name: tc.Name, Arguments: tc.Arguments},
		})
	}
	return out
}

// FromEinoMessage eino schema.Message → chat.ChatResponse（含工具调用回映射）。
func FromEinoMessage(m *schema.Message) chat.ChatResponse {
	resp := chat.ChatResponse{Content: m.Content}
	if len(m.ToolCalls) > 0 {
		resp.ToolCalls = make([]chat.ToolCall, 0, len(m.ToolCalls))
		for _, tc := range m.ToolCalls {
			resp.ToolCalls = append(resp.ToolCalls, chat.ToolCall{
				ID:        tc.ID,
				Name:      tc.Function.Name,
				Arguments: tc.Function.Arguments,
			})
		}
	}
	return resp
}

// ToEinoTools chat.ToolSpec → eino ToolInfo。Parameters 是 JSON Schema 文本：
// 解析为 openapi3.Schema（空串 = 不声明参数模式）。
func ToEinoTools(specs []chat.ToolSpec) ([]*schema.ToolInfo, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	out := make([]*schema.ToolInfo, 0, len(specs))
	for _, s := range specs {
		info := &schema.ToolInfo{Name: s.Name, Desc: s.Description}
		if s.Parameters != "" {
			var sch ejsonschema.Schema
			if err := json.Unmarshal([]byte(s.Parameters), &sch); err != nil {
				return nil, errors.Wrapf(err, "convert: 工具 %q 的 Parameters 不是合法 JSON Schema", s.Name)
			}
			info.ParamsOneOf = schema.NewParamsOneOfByJSONSchema(&sch)
		}
		out = append(out, info)
	}
	return out, nil
}
