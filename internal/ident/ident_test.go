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

func TestCheckKVEntry(t *testing.T) {
	k, ok := CheckKVEntry("FOO=bar=baz")
	if !ok || k != "FOO" {
		t.Fatalf("合法 K=V 解析错: k=%q ok=%v", k, ok)
	}
	for _, bad := range []string{"NOEQ", "=val", "  =val", " FOO=val", "FOO =val"} {
		if _, ok := CheckKVEntry(bad); ok {
			t.Fatalf("非法 K=V %q 应被拒", bad)
		}
	}
}
