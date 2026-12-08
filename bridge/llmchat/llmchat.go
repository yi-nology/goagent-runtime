// Package llmchat 把家族模型面 github.com/oagentkit/llm（eino 栈）适配成
// goagent-runtime 的 chat.Model——家族钦定适配器：宿主不必各写一座桥。
//
// 为什么是独立嵌套模块：runtime 主 module 的声明面是「模型接缝只有 chat.Model，
// 生产代码零 LLM SDK import」（ADR-0003）。本包要 import llm（它背后是
// cloudwego/eino），放主 module 会打破那条声明；放 llm 仓则构成 llm(t2)→
// runtime(装配层) 的反向依赖。嵌套模块让「LLM SDK 边」只出现在 bridge 内，
// 与 sqliteadapter/pgstore 的「驱动边只在此包」是同一条纪律的第三个实例。
//
// # 归并语义边界
//
// 流式路径只负责**搬运**：eino 的分片按 Index 归组是 chat.DeltaAggregator 的
// 职责（框架一份实现），本包只把它喂给归并器得出最终响应——宿主侧的
// OnDelta 仍逐片收到原始片段。裸模型路径的降级语义跟随底层模型：RawModel()
// 返回的若是 llm 的 FailoverModel，首块前失败仍会切模型；若是普通模型，
// 则无降级——这是 llm.Generator.RawModel() 接口的既有契约，本包不另造
// 第二套降级。
// 生命周期: Experimental（v0.9.0 定级基线；ADR-004 波次接入 api-lifecycle 清单）
package llmchat

import (
	"context"
	"io"

	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/oagentkit/llm"
	"github.com/oekit/pkg/errors"
	"github.com/yi-nology/goagent-runtime/bridge/einochat/convert"
	"github.com/yi-nology/goagent-runtime/chat"
)

// Option 桥接选项。
type Option func(*options)

type options struct {
	// stage Generate 路径的 stage 标识（llm 的预算/观测按 stage 分账）。
	stage string
}

// WithStage 设置 Generate 路径的 stage 标识（缺省 "chat"）。
func WithStage(stage string) Option {
	return func(o *options) { o.stage = stage }
}

// Model llm.Generator → chat.Model 适配器。
type Model struct {
	g     llm.Generator
	base  model.BaseChatModel // RawModel 摘出的裸模型：工具调用与流式经它下发
	stage string
}

// New 构造适配器。g 的 RawModel() 必须非 nil（llm.Client/Resilient 均满足）。
func New(g llm.Generator, opts ...Option) (*Model, error) {
	base := g.RawModel()
	if base == nil {
		return nil, errors.New("llmchat: Generator.RawModel() 为 nil，无法承接工具调用路径")
	}
	o := &options{stage: "chat"}
	for _, f := range opts {
		f(o)
	}
	return &Model{g: g, base: base, stage: o.stage}, nil
}

// Chat 实现 chat.Model：带工具走裸模型路径（WithTools）；不带工具且要流式
// 走 Stream 搬运；否则走 Generator.Generate（保留 llm 的 stage 分账面）。
func (m *Model) Chat(ctx context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	msgs, err := convert.ToEinoMessages(req.Messages)
	if err != nil {
		return chat.ChatResponse{}, err
	}
	toolInfos, err := convert.ToEinoTools(req.Tools)
	if err != nil {
		return chat.ChatResponse{}, err
	}

	var resp *schema.Message
	switch {
	case len(req.Tools) > 0:
		opts := []model.Option{}
		if len(toolInfos) > 0 {
			opts = append(opts, model.WithTools(toolInfos))
		}
		resp, err = m.base.Generate(ctx, msgs, opts...)
	case req.OnDelta != nil:
		return m.chatStream(ctx, msgs, req.OnDelta)
	default:
		resp, err = m.g.Generate(ctx, m.stage, msgs)
	}
	if err != nil {
		return chat.ChatResponse{}, err
	}
	return convert.FromEinoMessage(resp), nil
}

// chatStream 流式搬运：text/reasoning 逐片转发给 OnDelta，工具调用片段带
// Index 原样转发，usage 从 ResponseMeta.TokenUsage 派生；同时喂给
// DeltaAggregator 得出最终响应（归并规则框架侧一份，本包不重写）。
func (m *Model) chatStream(ctx context.Context, msgs []*schema.Message, onDelta func(chat.Delta)) (chat.ChatResponse, error) {
	sr, err := m.base.Stream(ctx, msgs)
	if err != nil {
		return chat.ChatResponse{}, err
	}
	defer sr.Close()

	agg := chat.DeltaAggregator{}
	// 工具片段的 index 分配（issue #129）。
	//
	// 归并键只有 **index**：chat.DeltaAggregator 严格按 f.Index 归组
	//（Index < 0 的片段被丢弃）。所以片段的 index 必须由本包分对，否则
	// 一个逻辑调用会被拆成 N 个残缺调用（参数拼不全、ID 丢失）。
	//
	// 为什么不能拿指针当键：sr.Recv() 每次返回**新对象**，
	// &msg.ToolCalls[i] 逐条新分配 ⇒ map[*schema.ToolCall]int 恒不命中，
	// 那段「命中就复用」的分支是**死逻辑**；恒不命中之后，Index==nil 的
	// 兜底给每片发一个递增新 index ⇒ 碎片化就是这么来的。
	//
	// 现在的口径（三档）：
	//  1. 适配器填了 Index ⇒ 直接用（它就是适配器给的归组键）；
	//  2. 没填 Index 但有 ID ⇒ 按**调用身份**归组：同 ID 的片段归同一
	//     index，参数能拼全；
	//  3. 既没 Index 也没 ID ⇒ 无从判定片段归属，fail-fast 报错——
	//     宁可显式失败，也不静默产出碎片（issue 建议切片 2）。
	byID := map[string]int{}
	nextIndex := 0
	for {
		msg, rerr := sr.Recv()
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return chat.ChatResponse{}, rerr
		}
		if msg == nil {
			continue
		}
		if msg.ReasoningContent != "" {
			onDelta(chat.Delta{Kind: chat.DeltaKindReasoning, Text: msg.ReasoningContent})
		}
		if msg.Content != "" {
			onDelta(chat.Delta{Kind: chat.DeltaKindText, Text: msg.Content})
			agg.Add(chat.Delta{Kind: chat.DeltaKindText, Text: msg.Content})
		}
		for i := range msg.ToolCalls {
			tc := &msg.ToolCalls[i]
			var idx int
			switch {
			case tc.Index != nil:
				idx = *tc.Index
				// 显式 index 是权威归组键；同时记住**调用身份**——有的适配器
				// 只在首片填 Index、后续片只带 ID，靠这张表归回同一次调用。
				if tc.ID != "" {
					byID[tc.ID] = idx
				}
				// 兜底 index 不得与已见的显式 index 撞号。
				if idx >= nextIndex {
					nextIndex = idx + 1
				}
			case tc.ID != "":
				seen, ok := byID[tc.ID]
				if !ok {
					seen = nextIndex
					nextIndex++
					byID[tc.ID] = seen
				}
				idx = seen
			default:
				// 既无 Index 又无 ID ⇒ 片段归属不可判定。显式报错，不猜。
				return chat.ChatResponse{}, errors.New(
					"llmchat: 适配器未填工具调用的 Index/ID，流式工具归并不可靠")
			}
			frag := chat.ToolCallFragment{Index: idx, ID: tc.ID, Name: tc.Function.Name, Arguments: tc.Function.Arguments}
			onDelta(chat.Delta{Kind: chat.DeltaKindToolCall, ToolCall: &frag})
			agg.Add(chat.Delta{Kind: chat.DeltaKindToolCall, ToolCall: &frag})
		}
		if msg.ResponseMeta != nil && msg.ResponseMeta.Usage != nil {
			u := chat.Usage{
				PromptTokens:     msg.ResponseMeta.Usage.PromptTokens,
				CompletionTokens: msg.ResponseMeta.Usage.CompletionTokens,
				TotalTokens:      msg.ResponseMeta.Usage.TotalTokens,
			}
			onDelta(chat.Delta{Kind: chat.DeltaKindUsage, Usage: &u})
			agg.Add(chat.Delta{Kind: chat.DeltaKindUsage, Usage: &u})
		}
	}
	out := agg.Response()
	if len(out.ToolCalls) == 0 && out.Content == "" {
		// 流式全空：宁可上抛错误也不返回空响应（空响应会骗过 loop 的终答判定）。
		return chat.ChatResponse{}, errors.New("llmchat: 流式无任何片段")
	}
	return out, nil
}

// eino↔chat 的形状映射已提炼到共享包 bridge/einochat/convert（#60）：
// 转换函数是纯形状映射（不含模型调用编排）⇒ llmchat 与宿主适配器共用同一份底座
// ⇒ 两份实现不会再各改各的（漂移面收敛为一份）。
// 编排面（模型调用 / per-call Option / 降级语义）仍留在本包。
