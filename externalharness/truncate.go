package externalharness

import (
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
// 与 TruncateHead 同源同口径（issue #133）。判据单源 stringx.TruncTailBytes
// （oekit/pkg#720，TruncBytes 的保尾对偶；procx.tailSnippet 同波归一）：
// 切点前移找码点起点（丢掉切点处那半个码点），结果只会比 limit 更短，不会更长。
func TruncateTail(s string, limit int) string {
	out, _ := stringx.TruncTailBytes(s, limit)
	return out
}
