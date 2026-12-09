package externalharness

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/oagentkit/tools/acpx/codexparse"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// codexEventSummary 从 `codex exec --json` 的 JSONL 事件里收拢出的事实。
type codexEventSummary struct {
	Session          delegate.ExternalSessionID
	Message          string
	Usage            bool
	PromptTokens     int64
	CompletionTokens int64
	TotalTokens      int64
	Failure          string
	BadLines         []string
}

// parseCodexOutput 把 Codex 的进程结果解释成 kernel 契约的结果三轴。
//
// 输出是不可信数据：JSONL 逐行解析；无法解析的行只有在**没有任何有效事件**
// 时才判失败（单行警告不该把一次成功执行判红）。但有事件也有坏行时**不许
// 冒充完整成功**：完整性降级为 partial 并列出缺失项（issue #177 §4 第 4 条
// ——协议解析失败必须钉死为 partial + 显式缺失项）。进程退出码与 error 事件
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
		if len(ev.BadLines) > 0 {
			// 协议解析失败：即便执行失败，也不能冒充「产出完整」。
			completeness = delegate.CompletenessPartial
			missing = append(missing, "codex JSONL 有 "+strconv.Itoa(len(ev.BadLines))+
				" 行无法解析（已丢弃）："+ev.BadLines[0])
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
			errors.Newf("externalharness: codex 结构化输出不是合法 JSON（schema=%s）", opts.SchemaPath)
	}
	// 坏行 = 协议解析失败：执行仍然算完成（不因一行噪声判红），但完整性
	// 必须降级并说清缺了什么——「不报错」不等于「产出完整」。
	completeness := delegate.CompletenessFull
	var missing []string
	if len(ev.BadLines) > 0 {
		completeness = delegate.CompletenessPartial
		missing = []string{"codex JSONL 有 " + strconv.Itoa(len(ev.BadLines)) +
			" 行无法解析（已丢弃）：" + ev.BadLines[0]}
	}
	return delegate.Receipt{Status: delegate.StatusCompleted, Summary: ev.Message},
		delegate.Result{
			Lifecycle:       delegate.LifecycleCompleted,
			Completeness:    completeness,
			Certainty:       delegate.CertaintyKnown,
			Missing:         missing,
			ExternalSession: ev.Session,
			UsageReporting:  ev.Usage,
		}, nil
}

// scanCodexEvents 扫描 JSONL；最后一条 agent_message 生效，error 事件优先。
//
// 协议判定单源 acpx/codexparse（oagentkit/tools#225 收编件）：会话多键名、
// 消息多形态、失败分类、用量别名 + total_cost_usd 不冒充用量、坏行码点对齐
// 样本，全在该内核；本函数只剩「whole-output 收拢政策」的装配（runtime 侧
// 政策：逐字段取最后一个非零值）。
func scanCodexEvents(stdout string) codexEventSummary {
	s := codexparse.Scan(stdout)
	return codexEventSummary{
		Session:          delegate.ExternalSessionID(s.Session),
		Message:          s.Message,
		Usage:            s.HasUsage,
		PromptTokens:     s.Usage.PromptTokens,
		CompletionTokens: s.Usage.CompletionTokens,
		TotalTokens:      s.Usage.TotalTokens,
		Failure:          s.Failure,
		BadLines:         s.BadLines,
	}
}

// codexSession / codexMessage / codexFailure / codexUsageCounts /
// collectText / asMap / asString / truncateText 已随协议判定收编
// acpx/codexparse（tools#225）删除——契约测试单源在 codexparse 包，
// 本仓不再保留第二份。

