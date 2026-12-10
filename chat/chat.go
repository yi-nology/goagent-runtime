// Package chat —— AgentLoop 与模型之间的**供应商中立窄接口**。
//
// # 为什么本包存在（装配层的接缝设计）
//
// goagent-kernel 的纪律是「内核不调 LLM」；装配层必须把模型接进来，但
// 接成什么形状决定 runtime 的可测试性与供应商中立性：
//
//  1. **窄接口**：Model 只有一个 Chat 方法。任何供应商（eino / OpenAI SDK /
//     自研网关）包一层适配即可接入，runtime 不 import 任何具体 SDK。
//  2. **纯数据结构**：Message/ToolCall 是普通结构体，序列化进 checkpoint
//     快照后恢复，不携带任何供应商特有句柄。
//  3. **工具调用 ID 由 loop 铸造**（见 agentloop 的 NewID 注入点）：
//     ID 是幂等键的原材料，必须由编排侧生成并在恢复后保持一致，
//     不能让模型供应商自由发挥。
//
// # 类型面归属（ADR-0021，修订 ADR-0003/0009 的类型面归属）
//
// 中立**数据面**（Message/ToolCall/ToolSpec/Delta/ToolCallFragment/Usage/
// Response/DeltaAggregator 及 Role/DeltaKind 传输词）的定义单源在
// `oagentkit/agent/msg`——交换格式住在装配层的后果是四重身分叉
// （agent#193 实测）。本包退为**别名接缝层**：`type Message = msg.Message`
// 等别名与定义是同一类型，17 个消费文件、checkpoint 快照形态、bridge
// 适配器零改动；接缝判据不变——`chat.Model` 仍是本仓唯一模型窄接口
// （ChatRequest/Model 留守本包）。事件词表不在本包也不在 msg（ADR-0011
// 冻结在 agentloop）。
//
// 生命周期: Experimental（v0.9.0 定级基线；ADR-004 波次接入 api-lifecycle 清单）
package chat

import (
	"context"

	"github.com/oagentkit/agent/msg"
)

// 消息角色词表（与主流 chat API 同形；定义单源 agent/msg，本包转出）。
const (
	RoleSystem    = msg.RoleSystem
	RoleUser      = msg.RoleUser
	RoleAssistant = msg.RoleAssistant
	RoleTool      = msg.RoleTool
)

// 增量种类词表（Kind 取值；开放集，宿主可识别未知 Kind 透传；定义单源
// agent/msg，本包转出）。
const (
	DeltaKindText      = msg.DeltaKindText
	DeltaKindReasoning = msg.DeltaKindReasoning
	DeltaKindToolCall  = msg.DeltaKindToolCall
	DeltaKindUsage     = msg.DeltaKindUsage
)

// 中立数据面类型的别名（ADR-0021：定义单源 oagentkit/agent/msg——
// 别名与定义是同一类型，不是转换层）。

// ToolCall 模型请求的一次工具调用。
type ToolCall = msg.ToolCall

// Message 一轮对话中的一条消息。
type Message = msg.Message

// ToolSpec 暴露给模型的工具面（描述 + 参数模式）。
type ToolSpec = msg.ToolSpec

// Delta 流式增量（OnDelta 回调输入；模型支持流式时逐片调用）。
type Delta = msg.Delta

// ToolCallFragment 工具调用的流式片段（同一 Index 的片段归并成一次调用）。
type ToolCallFragment = msg.ToolCallFragment

// Usage token 计量（增量语义；canonical 五字段——CachedTokens/
// ReasoningTokens 随单源生效，止住口径分叉）。
type Usage = msg.Usage

// ChatResponse 一次模型调用响应（形状单源 msg.Response——归并器
// DeltaAggregator.Response() 的返回类型，定义随 ADR-0021 迁 agent 仓）。
type ChatResponse = msg.Response

// DeltaAggregator 流式片段归并器（判据单源 agent/msg：按 Index 归组、
// usage 增量累加、Index<0 丢弃记账、零值可用）。
type DeltaAggregator = msg.DeltaAggregator

// ChatRequest 一次模型调用请求（接缝侧信封，留守本包）。
type ChatRequest struct {
	Messages []Message
	Tools    []ToolSpec
	// OnDelta 可选流式增量回调：非 nil 且模型支持流式时逐片回调（文本
	// 旁路面），最终结果仍经 ChatResponse 返回——回调不改变响应语义；
	// 不支持流式的实现可不调用（宿主降级整段接收，nil 语义同缺省）。
	OnDelta func(Delta)
}

// Model 供应商中立的模型调用接口——runtime 唯一需要的模型面。
type Model interface {
	Chat(ctx context.Context, req ChatRequest) (ChatResponse, error)
}
