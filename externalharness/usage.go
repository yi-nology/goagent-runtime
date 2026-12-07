package externalharness

// Usage 一次外部执行的 Token 用量（数值由 Adapter 从输出解析；未知时不算）。
type Usage struct {
	// PromptTokens 输入 token 数。
	PromptTokens int64
	// CompletionTokens 输出 token 数。
	CompletionTokens int64
	// TotalTokens 合计（解析不到合计时由 Adapter 自算）。
	TotalTokens int64
}

// UsageReporter 可选能力面：Adapter 能从进程输出里解析出 Token 用量。
//
// 不实现即视为「不采集数值」（delegate.Result 仍可声明 UsageReporting，
// 那只表示执行方声称有用量，不承载数值）。Executor 在收口事件里带上本
// 接口的返回值；没有数值时 Event.UsageReported=false（unknown，不补零）。
type UsageReporter interface {
	Usage(inv Invocation, out RunOutput) (Usage, bool)
}
