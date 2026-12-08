package observe

import (
	"strings"
	"testing"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// TestRedactSinkMasksCredentialsInPayload 载荷字符串值经 logredact 打码，
// 非字符串值原样透传，且不改写原事件（共享 map 的拷贝纪律）。
func TestRedactSinkMasksCredentialsInPayload(t *testing.T) {
	original := map[string]any{
		"content": "postgres://admin:hunter2@db.internal:5432/prod",
		"bytes":   42,
		"ok":      true,
	}
	ev := eventbus.Event{SessionID: "s-1", Type: "agent.tool_result", Payload: original}

	var got eventbus.Event
	sink := RedactSink(func(e eventbus.Event) { got = e }, nil)
	sink(ev)

	if !strings.Contains(got.Payload["content"].(string), "***") {
		t.Fatalf("凭据未被脱敏: %v", got.Payload["content"])
	}
	if strings.Contains(got.Payload["content"].(string), "hunter2") {
		t.Fatalf("明文密码泄漏进观测面: %v", got.Payload["content"])
	}
	if got.Payload["bytes"] != 42 || got.Payload["ok"] != true {
		t.Fatalf("非字符串值应原样透传: %v", got.Payload)
	}
	// 拷贝纪律：原事件载荷不得被改写（广播/Joint 形态还会复用它）。
	if original["content"] != "postgres://admin:hunter2@db.internal:5432/prod" {
		t.Fatalf("原事件载荷被改写: %v", original["content"])
	}
}

// TestRedactSinkNilPayloadAndNilSink nil 载荷原样转发；nil sink 返回 nil。
func TestRedactSinkNilPayloadAndNilSink(t *testing.T) {
	if RedactSink(nil, nil) != nil {
		t.Fatal("nil sink 应返回 nil")
	}
	var got eventbus.Event
	sink := RedactSink(func(e eventbus.Event) { got = e }, nil)
	sink(eventbus.Event{SessionID: "s-2"})
	if got.SessionID != "s-2" || got.Payload != nil {
		t.Fatalf("nil 载荷应原样转发: %+v", got)
	}
}
