package externalharness

import (
	"unicode/utf8"

	"github.com/oekit/pkg/stringx"
)

// TruncateHead 按**字节**上限截取 s 的头部，并把切点回退到码点边界。
//
// 委托单源 oekit/pkg/stringx.TruncBytes：按字节预算截断并在切点落入多字节
// UTF-8 字符中间时回退到 RuneStart 边界，避免腰斩中文产出 \ufffd（issue #133）。
// 回退只会让结果更短（最多少一个码点），不会超过 limit。
func TruncateHead(s string, limit int) string {
	out, _ := stringx.TruncBytes(s, limit)
	return out
}

// TruncateTail 按**字节**上限保留 s 的尾部，并把切点对齐到码点边界。
//
// 与 TruncateHead 同源同口径（issue #133）。尾部对齐的方向是**向前**找
// 码点起点（丢掉切点处那半个码点），与 procx 的 tailSnippet 逐字同源：
// 结果只会比 limit 更短，不会更长。
func TruncateTail(s string, limit int) string {
	if limit <= 0 {
		return ""
	}
	if len(s) <= limit {
		return s
	}
	cut := len(s) - limit
	// cut < len(s) 恒成立（len(s) > limit）；utf8.RuneStart 对非法字节也返回
	// true（非 10xxxxxx 续字节），故不会越过一个坏序列继续回退。
	for cut < len(s) && !utf8.RuneStart(s[cut]) {
		cut++
	}
	return s[cut:]
}
