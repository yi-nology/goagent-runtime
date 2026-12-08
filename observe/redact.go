// redact.go —— 观测面凭据脱敏包装器：Sink 在落日志/审计前把事件载荷里的
// 凭据打码（判定单源在 oagentkit/guardx/logredact，本包只做装配，不重写判定）。
package observe

import (
	"github.com/oagentkit/guardx/logredact"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// RedactSink 把 sink 包一层 logredact 脱敏：Payload 内的字符串值经
// logredact.Redact 模式化打码（URL/连接串凭据 → ***，已知键族整值掩码）。
//
// 为什么在事件面打码而不是宿主日志面各自为政：工具结果与 content_delta
// 会把模型/工具产出的原文广播给 Observer（宿主落审计日志/转发 SSE 时凭据
// 原样可见）——脱敏判定收在 logredact 单源，各宿主不再各写一套掩码口径。
//
// 深拷贝纪律：Payload 是共享 map（进程内广播 / Joint 形态还会复用）⇒ 这里
// 重建一层 map 并只改写字符串值，不改写原事件；非字符串值原样透传（数值/
// 布尔无凭据语义）。redact 为 nil = 不脱敏原样返回 sink（组装期防御）。
func RedactSink(sink Sink, redact func(string) string) Sink {
	if sink == nil {
		return nil
	}
	if redact == nil {
		redact = logredact.Redact
	}
	return func(ev eventbus.Event) {
		if ev.Payload != nil {
			ev.Payload = redactPayload(ev.Payload, redact)
		}
		sink(ev)
	}
}

// redactPayload 重建 Payload map：字符串值逐个过 redact，其余值原样共享。
func redactPayload(payload map[string]any, redact func(string) string) map[string]any {
	out := make(map[string]any, len(payload))
	for k, v := range payload {
		if s, ok := v.(string); ok {
			out[k] = redact(s)
			continue
		}
		out[k] = v
	}
	return out
}
