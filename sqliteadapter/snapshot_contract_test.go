// snapshot_contract_test.go —— 快照面的两条判据：
//
//   - TestSnapshotSatisfiesKernelCASContract：kernel 的 RunCAS 共享契约套件
//     （8 场景，含 version_roundtrip）。runtime 不另写一套 CAS 判据——同一段
//     语义由 kernel 的套件钉（kernel#685）。
//   - TestEnsureSchemaAddsVersionColumnToLegacyDB：**旧库**补版本位列。
//     CREATE TABLE IF NOT EXISTS 对既有表不动 ⇒ 新增的列只有靠补列才出现在
//     旧库上；不补的话新代码的 INSERT 会在运行期报 no such column。
package sqliteadapter

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/sidetest"
)

// TestSnapshotSatisfiesKernelCASContract 用 kernel 的 RunCAS 共享契约套件钉
// SQLite 快照面。工厂每个子测试开一份全新库（子测试之间不共享状态）。
func TestSnapshotSatisfiesKernelCASContract(t *testing.T) {
	sidetest.RunCAS(t, func(t *testing.T) checkpoint.StoreCAS {
		return openStore(t).Snapshots()
	})
}

// TestEnsureSchemaAddsVersionColumnToLegacyDB 旧库（无版本列）执行 EnsureSchema
// 后补列成功、可重复执行，既有快照读回即初版语义（版本位 0）。
//
// 判据四条：
//   - 补列幂等：连跑两次不报错（没有 ADD COLUMN IF NOT EXISTS 可依赖）；
//   - 既有行不丢：旧快照的序号原样读回，版本位为 0；
//   - 新代码可写可读：带非零版本位的快照往返不丢（kernel#687 的保真义务）；
//   - 旧写入形态仍成立：不写版本列的 INSERT 落默认值 0（滚动升级期间新旧
//     二进制可能同时写同一个库）。
func TestEnsureSchemaAddsVersionColumnToLegacyDB(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("打开失败: %v", err)
	}
	defer func() { _ = s.Close() }()
	ctx := snapCtx(t)

	// 造旧库：v0.20.0 及之前的 gak_snapshot（无版本列），带一行既有快照。
	legacy := `CREATE TABLE gak_snapshot (
	run_id TEXT PRIMARY KEY,
	seq    INTEGER NOT NULL,
	status TEXT    NOT NULL DEFAULT '',
	done   TEXT    NOT NULL DEFAULT '[]',
	fields TEXT    NOT NULL DEFAULT ''
);
INSERT INTO gak_snapshot (run_id, seq, status, done, fields)
VALUES ('r-legacy', 3, 'running', '[]', '');`
	if _, err := s.DB().ExecContext(context.Background(), legacy); err != nil {
		t.Fatalf("造旧库失败: %v", err)
	}

	// 补列幂等：连跑两次。
	for i := 0; i < 2; i++ {
		if err := s.EnsureSchema(ctx); err != nil {
			t.Fatalf("第 %d 次 EnsureSchema 失败: %v", i+1, err)
		}
	}

	// 既有行不丢，版本位为 0（初版语义）。
	got, err := s.Snapshots().Load(ctx, "r-legacy")
	if err != nil {
		t.Fatalf("补列后读既有快照失败: %v", err)
	}
	if got.Seq != 3 || got.SchemaVersion != 0 {
		t.Fatalf("既有快照应原样读回且版本位为 0，实得 seq=%d schema_version=%d", got.Seq, got.SchemaVersion)
	}

	// 新代码可写可读：带非零版本位往返不丢。
	withVersion := checkpoint.Snapshot{RunID: "r-legacy", Seq: 4, Status: "running", SchemaVersion: 7}
	if err := s.Snapshots().SaveIfNewer(ctx, withVersion); err != nil {
		t.Fatalf("带版本位的快照落库失败: %v", err)
	}
	if got, err = s.Snapshots().Load(ctx, "r-legacy"); err != nil {
		t.Fatalf("读带版本位的快照失败: %v", err)
	}
	if got.Seq != 4 || got.SchemaVersion != 7 {
		t.Fatalf("版本位应逐字保真，实得 seq=%d schema_version=%d（want 4 / 7）", got.Seq, got.SchemaVersion)
	}

	// 旧写入形态仍成立：不写版本列的 INSERT 落默认值 0。
	if _, err := s.DB().ExecContext(context.Background(),
		`INSERT INTO gak_snapshot (run_id, seq, status, done, fields)
		 VALUES ('r-old-writer', 1, 'running', '[]', '')`); err != nil {
		t.Fatalf("旧写入形态（不带版本列）失败: %v", err)
	}
	if got, err = s.Snapshots().Load(ctx, "r-old-writer"); err != nil {
		t.Fatalf("读旧写入形态的快照失败: %v", err)
	}
	if got.SchemaVersion != 0 {
		t.Fatalf("不带版本列的写入应落默认值 0，实得 %d", got.SchemaVersion)
	}
}
