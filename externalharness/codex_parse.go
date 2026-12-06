package externalharness

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// codexEventSummary 从 `codex exec --json` 的 JSONL 事件里收拢出的事实。
type codexEventSummary struct {
	Session  delegate.ExternalSessionID
	Message  string
	Usage    bool
	Failure  string
	BadLines []string
}

// parseCodexOutput 把 Codex 的进程结果解释成 kernel 契约的结果三轴。
//
// 输出是不可信数据：JSONL 逐行解析；无法解析的行只有在**没有任何有效事件**
// 时才判失败（单行警告不该把一次成功执行判红）。进程退出码与 error 事件
// 都归到 failed；执行失败前已产出消息/用量时标 partial（kernel v0.81.1 起
// Completeness 与 Lifecycle 正交）。
func parseCodexOutput(opts CodexOptions, _ Invocation, out RunOutput) (delegate.Receipt, delegate.Result, error) {
	ev := scanCodexEvents(out.Stdout)

	failure := ev.Failure
	if failure == "" && out.ExitCode != 0 {
		failure = tail(out.Stderr)
		if strings.TrimSpace(failure) == "" {
			failure = fmt.Sprintf("codex 退出码 %d", out.ExitCode)
		}
	}
	if failure != "" {
		completeness := delegate.CompletenessFull
		var missing []string
		if strings.TrimSpace(ev.Message) != "" || ev.Usage {
			completeness = delegate.CompletenessPartial
			missing = []string{"执行失败前的产出不完整"}
		}
		return delegate.Receipt{Status: delegate.StatusFailed, Failure: failure},
			delegate.Result{
				Lifecycle:       delegate.LifecycleFailed,
				Completeness:    completeness,
				Certainty:       delegate.CertaintyKnown,
				Reason:          failure,
				Missing:         missing,
				ExternalSession: ev.Session,
				UsageReporting:  ev.Usage,
			}, nil
	}

	if strings.TrimSpace(ev.Message) == "" {
		if len(ev.BadLines) > 0 {
			return delegate.Receipt{}, delegate.Result{},
				errors.New("externalharness: codex JSONL 无法解析（" + ev.BadLines[0] + "）")
		}
		return delegate.Receipt{}, delegate.Result{},
			errors.New("externalharness: codex 没有产出 agent_message")
	}
	if opts.SchemaPath != "" && !json.Valid([]byte(ev.Message)) {
		return delegate.Receipt{}, delegate.Result{},
			fmt.Errorf("externalharness: codex 结构化输出不是合法 JSON（schema=%s）", opts.SchemaPath)
	}
	return delegate.Receipt{Status: delegate.StatusCompleted, Summary: ev.Message},
		delegate.Result{
			Lifecycle:       delegate.LifecycleCompleted,
			Completeness:    delegate.CompletenessFull,
			Certainty:       delegate.CertaintyKnown,
			ExternalSession: ev.Session,
			UsageReporting:  ev.Usage,
		}, nil
}

// scanCodexEvents 扫描 JSONL；最后一条 agent_message 生效，error 事件优先。
func scanCodexEvents(stdout string) codexEventSummary {
	var ev codexEventSummary
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			ev.BadLines = append(ev.BadLines, truncateText(line, 200))
			continue
		}
		if id := codexSession(obj); id != "" {
			ev.Session = id
		}
		if msg := codexMessage(obj); msg != "" {
			ev.Message = msg
		}
		if codexUsage(obj) {
			ev.Usage = true
		}
		if reason := codexFailure(obj); reason != "" {
			ev.Failure = reason
		}
	}
	return ev
}

// codexSession 从事件里取线程/会话标识（多种字段名，取第一个非空）。
func codexSession(obj map[string]any) delegate.ExternalSessionID {
	for _, key := range []string{"thread_id", "session_id", "conversation_id", "threadId", "sessionId"} {
		if s := asString(obj[key]); s != "" {
			return delegate.ExternalSessionID(s)
		}
	}
	for _, key := range []string{"thread", "session"} {
		if nested := asMap(obj[key]); nested != nil {
			if s := asString(nested["id"]); s != "" {
				return delegate.ExternalSessionID(s)
			}
		}
	}
	return ""
}

// codexMessage 从事件里取 agent 最终消息（兼容多种事件形态）。
func codexMessage(obj map[string]any) string {
	switch asString(obj["type"]) {
	case "agent_message", "assistant_message":
		return asString(obj["text"])
	case "item.completed", "item.updated", "item.started":
		return codexMessageItem(asMap(obj["item"]))
	case "message":
		if asString(obj["role"]) != "assistant" {
			return ""
		}
		if s := asString(obj["content"]); s != "" {
			return s
		}
		return collectText(obj["content"])
	case "response.completed":
		if resp := asMap(obj["response"]); resp != nil {
			return collectText(resp["output"])
		}
	}
	if item := asMap(obj["item"]); item != nil {
		if msg := codexMessageItem(item); msg != "" {
			return msg
		}
	}
	return ""
}

func codexMessageItem(item map[string]any) string {
	if item == nil {
		return ""
	}
	switch asString(item["type"]) {
	case "agent_message", "assistant_message", "message":
		if s := asString(item["text"]); s != "" {
			return s
		}
		return collectText(item["content"])
	}
	return ""
}

// codexFailure 从事件里取失败原因（error / turn.failed / item error）。
func codexFailure(obj map[string]any) string {
	typ := strings.ToLower(asString(obj["type"]))
	if typ == "error" || typ == "turn.failed" || typ == "stream_error" ||
		strings.Contains(typ, "failed") {
		if s := asString(obj["message"]); s != "" {
			return s
		}
		if s := asString(obj["error"]); s != "" {
			return s
		}
		if errObj := asMap(obj["error"]); errObj != nil {
			if s := asString(errObj["message"]); s != "" {
				return s
			}
		}
	}
	if item := asMap(obj["item"]); item != nil && strings.Contains(strings.ToLower(asString(item["type"])), "error") {
		if s := asString(item["message"]); s != "" {
			return s
		}
	}
	return ""
}

// codexUsage 事件是否带用量报告（不校验数值；有键即视为上报，不补零）。
func codexUsage(obj map[string]any) bool {
	if _, ok := obj["total_cost_usd"]; ok {
		return true
	}
	for _, key := range []string{"usage", "token_usage", "tokenUsage"} {
		usage := asMap(obj[key])
		if usage == nil {
			continue
		}
		for _, k := range []string{
			"input_tokens", "output_tokens", "total_tokens",
			"inputTokens", "outputTokens", "totalTokens",
			"prompt_tokens", "completion_tokens",
		} {
			if _, ok := usage[k]; ok {
				return true
			}
		}
	}
	return false
}

// collectText 把 response.output / content 这类嵌套结构里的文本拼起来。
func collectText(v any) string {
	items, ok := v.([]any)
	if !ok {
		return asString(v)
	}
	var b strings.Builder
	for _, item := range items {
		switch t := item.(type) {
		case string:
			b.WriteString(t)
		case map[string]any:
			if text := asString(t["text"]); text != "" {
				b.WriteString(text)
				continue
			}
			if content := t["content"]; content != nil {
				b.WriteString(collectText(content))
			}
		}
	}
	return b.String()
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func truncateText(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "…"
}
