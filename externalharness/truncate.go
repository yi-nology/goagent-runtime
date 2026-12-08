package externalharness

import "unicode/utf8"

// TruncateHead 按**字节**上限截取 s 的头部，并把切点回退到码点边界。
//
// 为什么按字节：采集上限是内存闸（外部执行体的 stdout/stderr 可能整段是
// 二进制或超大），字节口径不吃亏；为什么还要回退：外部执行体的输出是
// **任选编码的字节流**，中文（UTF-8 三字节/字）在切点落在码点中间时会被
// 腰斩成非法 UTF-8 —— 下游 JSON 序列化产出 \ufffd 替换符，事件面 / Trace /
// 宿主日志里的截断样本不可读、不可 grep（issue #133）。
//
// 口径与 oekit/pkg procx 的 tailSnippet 同源（oekit/pkg#419 / agent#57 的
// 判词）：只在**合法 UTF-8 的输入**上保证输出合法；输入本身就是坏字节时
// 不修复（不猜编码），只保证不把一个完整码点切成两半。
//
// 回退只会让结果更短（最多少一个码点），不会超过 limit。
func TruncateHead(s string, limit int) string {
	if limit <= 0 {
		return ""
	}
	if len(s) <= limit {
		return s
	}
	cut := limit
	// cut < len(s) 恒成立（len(s) > limit）；utf8.RuneStart 对续字节
	// （10xxxxxx）返回 false ⇒ 往回退到下一个码点起点。
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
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
