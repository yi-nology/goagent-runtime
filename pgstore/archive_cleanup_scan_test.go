// archive_cleanup_scan_test.go —— 清理进度游标的纯逻辑用例（不连 PG，runtime#260）。
//
// 判据：清理按 keyset 窗口（进度游标 < 键 ≤ 导出上界）滚动推进，窗口扫完绕回
// 队头。⇒ 队头一批暂时清不了的行（活跃运行 / 未到保留期）只让轮次多转几圈，
// 其后已超期的行仍会在有限轮内被扫到（旧实现每轮从队头重读 ⇒ 永久看不到）。
//
// 真 PG 的落库/删除路径由 pgstore/archive_test.go 的
// TestArchiveCleanupBlockedHeadDoesNotStall 覆盖（无 GAK_PGREF_DSN 时显式 skip）。
package pgstore

import "testing"

// TestNumericCleanupStart 数值键清理起点：游标在窗口内 ⇒ 接着扫；已到窗口外
// （≥ upper）或为负 ⇒ 绕回 0（队头）。
func TestNumericCleanupStart(t *testing.T) {
	cases := []struct {
		after, upper, want int64
	}{
		{0, 20, 0},
		{5, 20, 5},
		{19, 20, 19},
		{20, 20, 0},
		{21, 20, 0},
		{-1, 20, 0},
	}
	for _, c := range cases {
		if got := numericCleanupStart(c.after, c.upper); got != c.want {
			t.Fatalf("numericCleanupStart(%d, %d) = %d，want %d", c.after, c.upper, got, c.want)
		}
	}
}

// TestKeyCleanupStart 字典序键清理起点（口径同数值键）。
func TestKeyCleanupStart(t *testing.T) {
	cases := []struct {
		after, upper, want string
	}{
		{"", "z", ""},
		{"a", "z", "a"},
		{"y", "z", "y"},
		{"z", "z", ""},
		{"zz", "z", ""},
	}
	for _, c := range cases {
		if got := keyCleanupStart(c.after, c.upper); got != c.want {
			t.Fatalf("keyCleanupStart(%q, %q) = %q，want %q", c.after, c.upper, got, c.want)
		}
	}
}

// TestCleanupScanRoundRobinCoversAllRows 队头一批不可清的行不得挡住其后已超期
// 的行（runtime#260）：模拟清理取批循环（与生产同一条起点/推进/绕回逻辑）。
func TestCleanupScanRoundRobinCoversAllRows(t *testing.T) {
	const upper int64 = 12
	const batch = 3
	const blocked int64 = 9 // 队头 1..9 暂时清不了；10..12 已超期可清

	read := func(after int64) []int64 {
		limit := upper - after
		if limit > batch {
			limit = batch
		}
		var out []int64
		for i := int64(0); i < limit; i++ {
			out = append(out, after+1+i)
		}
		return out
	}

	// 旧实现：每轮都从队头 (0, upper] 重读最老一批 ⇒ 永远只看到 1..3。
	oldSeen := map[int64]bool{}
	for round := 0; round < 4; round++ {
		for _, id := range read(numericCleanupStart(0, upper)) {
			oldSeen[id] = true
		}
	}
	for id := blocked + 1; id <= upper; id++ {
		if oldSeen[id] {
			t.Fatalf("前提不成立：队头重读不该看到 id=%d", id)
		}
	}

	// 新实现：进度游标按批前进，扫到窗口末尾绕回队头。
	seen := map[int64]bool{}
	after := int64(0)
	reached := 0
	for round := 0; round < 6; round++ {
		start := numericCleanupStart(after, upper)
		rows := read(start)
		if len(rows) == 0 && start > 0 {
			rows = read(0) // 一轮扫到末尾 ⇒ 绕回队头
		}
		if len(rows) == 0 {
			break
		}
		for _, id := range rows {
			seen[id] = true
			if id > blocked {
				reached++
			}
		}
		after = rows[len(rows)-1]
	}
	if reached == 0 {
		t.Fatalf("队头 %d 行不可清时，其后已超期的行始终没被扫到", blocked)
	}
	for id := int64(1); id <= upper; id++ {
		if !seen[id] {
			t.Fatalf("6 轮内仍没扫到 id=%d——进度游标没有按批推进或没有绕回", id)
		}
	}
}
