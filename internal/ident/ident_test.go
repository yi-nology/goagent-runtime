package ident

import "testing"

func TestCheckName(t *testing.T) {
	if err := CheckName("ID", "ok-1"); err != nil {
		t.Fatalf("合法名称被拒: %v", err)
	}
	for _, bad := range []string{"", "   ", " a", "a ", "a\nb", "a\rb", "a\x00b"} {
		if err := CheckName("ID", bad); err == nil {
			t.Fatalf("非法名称 %q 应被拒", bad)
		}
	}
}

func TestFirstNonEmpty(t *testing.T) {
	if got := FirstNonEmpty("", "", "a", "b"); got != "a" {
		t.Fatalf("got=%q want=a", got)
	}
	if got := FirstNonEmpty("", ""); got != "" {
		t.Fatalf("got=%q want empty", got)
	}
}
// TestCheckKVEntry 已随判据收编上游 envx（oekit/pkg#722）删除——判据的
// 契约测试在 envx 包（envx_test.go），本仓不保留第二份。
