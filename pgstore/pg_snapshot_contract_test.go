// pg_snapshot_contract_test.go —— 快照面的两条判据（PG 侧）：
//
//   - TestPGSnapshotSatisfiesKernelCASContract：kernel 的 RunCAS 共享契约套件
//     （8 场景，含 version_roundtrip）。runtime 不另写一套 CAS 判据——同一段
//     语义由 kernel 的套件钉（kernel#685）。
//   - TestEnsureSchemaAddsSnapshotVersionColumn：**旧库**补版本位列
//     （runtime#229，kernel#687）。CREATE TABLE IF NOT EXISTS 对既有表不动 ⇒
//     新增的列只有靠 snapshotVersionDDL 才出现在旧库上。
//
// # 门控
//
// 需要真实 PostgreSQL（GAK_PGREF_DSN，见 pg_test.go 的 requireDSN）：没有可连
// 的库时**显式跳过**并写明原因与起法，不在无库时伪造结果。
package pgstore

import (
	"context"
	"testing"

	"github.com/yi-nology/goagent-kernel/checkpoint"
	"github.com/yi-nology/goagent-kernel/sidetest"
)

// TestPGSnapshotSatisfiesKernelCASContract 用 kernel 的 RunCAS 共享契约套件钉
// PG 快照面。工厂每个子测试开一份全新 schema（子测试之间不共享状态）。
func TestPGSnapshotSatisfiesKernelCASContract(t *testing.T) {
	dsn := requireDSN(t)
	sidetest.RunCAS(t, func(t *testing.T) checkpoint.StoreCAS {
		return freshStore(t, dsn).Snapshots()
	})
}

// TestEnsureSchemaAddsSnapshotVersionColumn 旧库（无版本列）执行 EnsureSchema
// 后补列成功、可重复执行，既有快照读回即初版语义（版本位 0）。
//
// 判据四条：
//   - 补列幂等：连跑两次不报错；
//   - 既有行不丢：旧快照的序号原样读回，版本位为 0；
//   - 新代码可写可读：带非零版本位的快照往返不丢（kernel#687 的保真义务）；
//   - 旧写入形态仍成立：不写版本列的 INSERT 落默认值 0（滚动升级期间新旧
//     二进制可能同时写同一个库）。
func TestEnsureSchemaAddsSnapshotVersionColumn(t *testing.T) {
	dsn := requireDSN(t)
	admin := basePool(t, dsn)
	ctx := context.Background()
	schema, err := NewSchema(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = DropSchema(ctx, admin, schema) })

	// 旧形态（v0.20.0 及之前的 pgref_snapshot：无版本列），带一行既有快照。
	pool := schemaPool(t, dsn, schema)
	const legacyDDL = `
CREATE TABLE pgref_snapshot (
    run_id TEXT PRIMARY KEY, seq BIGINT NOT NULL, status TEXT NOT NULL DEFAULT '',
    done TEXT[] NOT NULL DEFAULT '{}', fields TEXT NOT NULL DEFAULT '');
INSERT INTO pgref_snapshot (run_id, seq, status, done, fields)
VALUES ('r-legacy', 3, 'running', '{}', '');`
	if _, err := pool.Exec(ctx, legacyDDL); err != nil {
		t.Fatalf("建旧 schema 失败: %v", err)
	}

	// 补列幂等：连跑两次。
	for i := 0; i < 2; i++ {
		if err := EnsureSchema(ctx, admin, schema); err != nil {
			t.Fatalf("第 %d 次 EnsureSchema 失败（必须幂等）: %v", i+1, err)
		}
	}

	snaps := NewSnapStore(pool)

	// 既有行不丢，版本位为 0（初版语义）。
	got, err := snaps.Load(ctx, "r-legacy")
	if err != nil {
		t.Fatalf("补列后读既有快照失败: %v", err)
	}
	if got.Seq != 3 || got.SchemaVersion != 0 {
		t.Fatalf("既有快照应原样读回且版本位为 0，实得 seq=%d schema_version=%d", got.Seq, got.SchemaVersion)
	}

	// 新代码可写可读：带非零版本位往返不丢。
	withVersion := checkpoint.Snapshot{RunID: "r-legacy", Seq: 4, Status: "running", SchemaVersion: 7}
	if err := snaps.SaveIfNewer(ctx, withVersion); err != nil {
		t.Fatalf("带版本位的快照落库失败: %v", err)
	}
	if got, err = snaps.Load(ctx, "r-legacy"); err != nil {
		t.Fatalf("读带版本位的快照失败: %v", err)
	}
	if got.Seq != 4 || got.SchemaVersion != 7 {
		t.Fatalf("版本位应逐字保真，实得 seq=%d schema_version=%d（want 4 / 7）", got.Seq, got.SchemaVersion)
	}

	// 旧写入形态仍成立：不写版本列的 INSERT 落默认值 0。
	if _, err := pool.Exec(ctx,
		`INSERT INTO pgref_snapshot (run_id, seq, status, done, fields)
		 VALUES ('r-old-writer', 1, 'running', '{}', '')`); err != nil {
		t.Fatalf("旧写入形态（不带版本列）失败: %v", err)
	}
	if got, err = snaps.Load(ctx, "r-old-writer"); err != nil {
		t.Fatalf("读旧写入形态的快照失败: %v", err)
	}
	if got.SchemaVersion != 0 {
		t.Fatalf("不带版本列的写入应落默认值 0，实得 %d", got.SchemaVersion)
	}
}
