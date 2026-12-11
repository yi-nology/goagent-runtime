// casretry_test.go —— CAS 竞争重试口径单源的判据（runtime#217）。
//
// 表驱动：口径三要素（重试次数、零退避、哨兵判定）逐项钉住——两份逐字双胞胎
// 合并成一份后，行为必须与合并前逐字一致。
package casretry_test

import (
	"fmt"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-runtime/internal/casretry"
)

// TestConfigRetryable 哨兵判定：只对**本包传入的哨兵**重试。
func TestConfigRetryable(t *testing.T) {
	sentinel := errors.New("casretry: 判据哨兵")
	other := errors.New("casretry: 别的哨兵")
	cfg := casretry.Config(sentinel)

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "哨兵本体可重试", err: sentinel, want: true},
		{name: "包装后的哨兵可重试", err: errors.Wrap(sentinel, "包一层"), want: true},
		{name: "别的哨兵不可重试", err: other, want: false},
		{name: "包装别的哨兵不可重试", err: errors.Wrap(other, "包一层"), want: false},
		{name: "无错误不可重试", err: nil, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cfg.Retryable(tc.err); got != tc.want {
				t.Fatalf("哨兵判定不对: got=%v want=%v (err=%v)", got, tc.want, tc.err)
			}
		})
	}
}

// TestConfigAttempts 重试次数固定为单源常量（两份双胞胎合并后不再各写一份）。
func TestConfigAttempts(t *testing.T) {
	cfg := casretry.Config(errors.New("casretry: 哨兵"))
	if cfg.Attempts != casretry.Attempts {
		t.Fatalf("重试次数应等于单源常量: got=%d want=%d", cfg.Attempts, casretry.Attempts)
	}
	if casretry.Attempts != 4 {
		t.Fatalf("重试次数口径变更需显式改单源常量: got=%d want=4", casretry.Attempts)
	}
	if cfg.Delay != 0 {
		t.Fatalf("零退避口径不得变: got=%s want=0s", cfg.Delay)
	}
}

// TestConfigIsIndependentPerSentinel 两份配置互不串味（各包各的哨兵）。
func TestConfigIsIndependentPerSentinel(t *testing.T) {
	a := errors.New("casretry: 哨兵 A")
	b := errors.New("casretry: 哨兵 B")
	cfgA := casretry.Config(a)
	cfgB := casretry.Config(b)
	if !cfgA.Retryable(a) || cfgA.Retryable(b) {
		t.Fatal("配置 A 只认哨兵 A")
	}
	if !cfgB.Retryable(b) || cfgB.Retryable(a) {
		t.Fatal("配置 B 只认哨兵 B")
	}
	_ = fmt.Sprint(a, b)
}
