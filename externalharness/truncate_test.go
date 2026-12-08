package externalharness

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// zhSample 中文样本（每字三字节）。截断点落在码点中间时，输出就是非法 UTF-8。
const zhSample = "外部执行体的输出是任选编码的字节流，中文输出被腰斩就不可读了"

func TestTruncateHeadKeepsRuneBoundary(t *testing.T) {
	// limit 故意落在「执」字中间（该字占 3 字节）⇒ 切点必须回退到它的起点。
	idx := strings.Index(zhSample, "执")
	limit := idx + 1

	got := TruncateHead(zhSample, limit)
	if !utf8.ValidString(got) {
		t.Fatalf("截断结果不是合法 UTF-8: %q", got)
	}
	if want := zhSample[:idx]; got != want {
		t.Fatalf("截断结果切点没对齐码点边界:\n got=%q\nwant=%q", got, want)
	}
	if len(got) > limit {
		t.Fatalf("截断结果 %d 字节，超过上限 %d", len(got), limit)
	}
	if !strings.HasPrefix(zhSample, got) {
		t.Fatalf("截断结果不是原串前缀: %q", got)
	}
}

func TestTruncateTailKeepsRuneBoundary(t *testing.T) {
	// limit 故意落在「字」字中间 ⇒ 切点必须向前对齐到下一个码点起点
	// （半个码点整个丢掉，不留残根）。
	idx := strings.Index(zhSample, "字")
	limit := len(zhSample) - idx - 1

	got := TruncateTail(zhSample, limit)
	if !utf8.ValidString(got) {
		t.Fatalf("截断结果不是合法 UTF-8: %q", got)
	}
	if want := zhSample[idx+len("字"):]; got != want {
		t.Fatalf("截断结果切点没对齐码点边界:\n got=%q\nwant=%q", got, want)
	}
	if len(got) > limit {
		t.Fatalf("截断结果 %d 字节，超过上限 %d", len(got), limit)
	}
	if !strings.HasSuffix(zhSample, got) {
		t.Fatalf("截断结果不是原串后缀: %q", got)
	}
}

func TestTruncateKeepsShortInputUntouched(t *testing.T) {
	if got := TruncateHead(zhSample, len(zhSample)); got != zhSample {
		t.Fatalf("未超限的输入被截断了: %q", got)
	}
	if got := TruncateTail(zhSample, len(zhSample)); got != zhSample {
		t.Fatalf("未超限的输入被截断了: %q", got)
	}
	if got := TruncateHead(zhSample, 0); got != "" {
		t.Fatalf("上限为 0 应返回空串: %q", got)
	}
	if got := TruncateTail(zhSample, -1); got != "" {
		t.Fatalf("上限为负应返回空串: %q", got)
	}
}

func TestTruncateKeepsASCIIIntact(t *testing.T) {
	const ascii = "0123456789abcdef"
	if got := TruncateHead(ascii, 8); got != "01234567" {
		t.Fatalf("ASCII 头部截断不对: %q", got)
	}
	if got := TruncateTail(ascii, 8); got != "89abcdef" {
		t.Fatalf("ASCII 尾部截断不对: %q", got)
	}
}

// TestTailKeepsRuneBoundary 是 executor.go tail() 的回归用例：stderr 是
// 外部执行体的原始字节流，截断点落在汉字中间 ⇒ Reason 里是半个字。
func TestTailKeepsRuneBoundary(t *testing.T) {
	stderr := strings.Repeat("中", 400) // 1200 字节，超过 tail() 的 512 字节上限
	got := tail(stderr)
	if !utf8.ValidString(got) {
		t.Fatalf("tail() 的结果不是合法 UTF-8: %q", got)
	}
	if !strings.HasPrefix(got, "…") {
		t.Fatalf("tail() 的截断结果应带省略号前缀: %q", got)
	}
	if !strings.HasSuffix(got, "中") {
		t.Fatalf("tail() 的截断结果应保住尾部: %q", got)
	}
	if len(got) > 3+512 { // 省略号「…」自身占 3 字节
		t.Fatalf("tail() 的结果 %d 字节，超过上限", len(got))
	}
}

// TestTruncateTextKeepsRuneBoundary 是 codex_parse.go truncateText() 的回归
// 用例：不可解析的 JSONL 行里常混着中文样本。
func TestTruncateTextKeepsRuneBoundary(t *testing.T) {
	line := strings.Repeat("错", 200) // 600 字节，超过 200 字节上限
	got := truncateText(line, 200)
	if !utf8.ValidString(got) {
		t.Fatalf("truncateText() 的结果不是合法 UTF-8: %q", got)
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("truncateText() 的截断结果应带省略号后缀: %q", got)
	}
	if len(got) != 198+len("…") {
		t.Fatalf("truncateText() 的结果 %d 字节，不是 198 字节 + 省略号", len(got))
	}
}
