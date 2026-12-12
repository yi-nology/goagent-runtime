// schema.go —— 建表 DDL（参考表，幂等）。
//
// 逐表对应关系见 doc.go。与 pgstore 的 pgref_* 同形：同样的键、同样的条件写、
// 同样的「一条带条件的 upsert 承担比较与写入」形态——只有方言不同。

package sqliteadapter

import (
	"context"
	"database/sql"

	"github.com/oekit/pkg/errors"
)

// schemaDDL 一套参考表（幂等：全部 CREATE TABLE IF NOT EXISTS）。
//
// 刻意放在 Go 侧而不是 init.sql：契约套件与参考部署都从这条路径建表，
// 单一来源，宿主抄它时不会抄到一份没人维护的 SQL 文件。
const schemaDDL = `
-- 工具调用账本（invocation.Store 的落点，P0-09/P0-10 闭合）。
-- 与 pgref_invocation 同形：同样的键（session_id + call_id）、同样的列语义、
-- 同样的「一条带条件的 UPDATE 承担比较与写入」形态——只有方言不同。
-- seq 同样由**存储侧铸造**（与 PG 侧的 IDENTITY 列同款职责，落到方言：
-- SQLite 用自增列做全局单调计数，PG 用 IDENTITY）。
CREATE TABLE IF NOT EXISTS gak_invocation (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT    NOT NULL,
    call_id     TEXT    NOT NULL,
    tool        TEXT    NOT NULL DEFAULT '',
    args_digest TEXT    NOT NULL DEFAULT '',
    args        BLOB,
    state       TEXT    NOT NULL,
    result      BLOB,
    reason      TEXT    NOT NULL DEFAULT '',
    UNIQUE (session_id, call_id)
);

CREATE TABLE IF NOT EXISTS gak_board_task (
    id     TEXT PRIMARY KEY,
    title  TEXT    NOT NULL DEFAULT '',
    deps   TEXT    NOT NULL DEFAULT '[]',
    state  TEXT    NOT NULL,
    owner  TEXT,
    token  TEXT,
    fence  INTEGER NOT NULL DEFAULT 0,
    until  INTEGER,
    seq    INTEGER NOT NULL DEFAULT 0,
    run_id TEXT    NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS gak_effect_action (
    tenant          TEXT    NOT NULL DEFAULT '',
    key             TEXT    NOT NULL,
    done            INTEGER NOT NULL DEFAULT 0,
    result          BLOB,
    uncertain       INTEGER NOT NULL DEFAULT 0,
    reason          TEXT    NOT NULL DEFAULT '',
    intent_resource TEXT,
    intent_fence    INTEGER,
    intent_holder   TEXT,
    intent_expires  INTEGER,
    recon_holder    TEXT,
    recon_expires   INTEGER,
    id_resource     TEXT,
    id_safety       INTEGER,
    id_payload_hash TEXT,
    PRIMARY KEY (tenant, key)
);

CREATE TABLE IF NOT EXISTS gak_effect_resource (
    tenant   TEXT    NOT NULL DEFAULT '',
    resource TEXT    NOT NULL,
    fence    INTEGER NOT NULL DEFAULT 0,
    holder   TEXT,
    until    INTEGER,
    PRIMARY KEY (tenant, resource)
);

CREATE TABLE IF NOT EXISTS gak_downstream (
    tenant     TEXT    NOT NULL DEFAULT '',
    resource   TEXT    NOT NULL,
    seen_fence INTEGER NOT NULL,
    value      TEXT    NOT NULL DEFAULT '',
    PRIMARY KEY (tenant, resource)
);

-- schema_version：快照的形状版本位（kernel v0.97.0 #687，逐字保真义务见
-- snapshot.go）。旧库靠 ensureSchema 末尾的幂等补列追平（见 ensureSnapshotVersionColumn）。
CREATE TABLE IF NOT EXISTS gak_snapshot (
    run_id         TEXT    PRIMARY KEY,
    seq            INTEGER NOT NULL,
    status         TEXT    NOT NULL DEFAULT '',
    done           TEXT    NOT NULL DEFAULT '[]',
    fields         TEXT    NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 0
);

-- 每租户一行水位：事件 ID 的铸造点（UPDATE … RETURNING 拿号并持行锁到提交）。
-- 回滚时 committed 随事务回滚 ⇒ 下次分配复用同一 ID ⇒ 序列空洞结构性不存在。
CREATE TABLE IF NOT EXISTS gak_event_watermark (
    tenant    TEXT PRIMARY KEY,
    committed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS gak_event (
    tenant      TEXT    NOT NULL DEFAULT '',
    id          INTEGER NOT NULL,
    session_id  TEXT    NOT NULL DEFAULT '',
    case_id     TEXT    NOT NULL DEFAULT '',
    step_id     INTEGER,
    type        TEXT    NOT NULL DEFAULT '',
    level       TEXT    NOT NULL DEFAULT 'info',
    payload     TEXT    NOT NULL DEFAULT '{}',
    occurred_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, id)
);

CREATE TABLE IF NOT EXISTS gak_tail_cursor (
    consumer   TEXT PRIMARY KEY,
    cursor_pos INTEGER NOT NULL DEFAULT 0 CHECK (cursor_pos >= 0)
);

CREATE TABLE IF NOT EXISTS gak_run (
    id     TEXT PRIMARY KEY,
    status TEXT    NOT NULL DEFAULT '',
    gen    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS gak_control_version (
    id  INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    ver INTEGER NOT NULL DEFAULT 0
);

INSERT INTO gak_control_version (id) VALUES (1) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS gak_control_effect (
    key       TEXT PRIMARY KEY,
    uncertain INTEGER NOT NULL DEFAULT 0,
    unsafe    INTEGER NOT NULL DEFAULT 0,
    resolved  TEXT    NOT NULL DEFAULT ''
);
`

// EnsureSchema 建好全部参考表（幂等，可重复执行）。
//
// 全部语句在**一个事务**里执行：建表中途失败不留半截 schema。
// DDL 的写锁升级在 SQLITE_BUSY 上不等 busy_timeout（实测），故建表只在
// 装配期做，不在运行期做。
func (s *Store) EnsureSchema(ctx context.Context) error {
	if err := s.ensureSchema(ctx, schemaDDL); err != nil {
		return errors.Wrapf(err, "sqliteadapter: 建表失败")
	}
	return nil
}

// ensureSchema 在一个事务里执行给定的 DDL，随后跑旧库补列（可注入，便于测试
// 中途失败形态）。
//
// DDL 做成参数是判据需求，不是设计洁癖：只有能注入「先建一张表、再执行一条
// 语法错误语句」的多语句 DDL，用例才能区分「一个事务内建表」与「裸跑逐条
// 提交」——后者在 autocommit 下会留下半截 schema（正是上面那句注释要防的事）。
//
// 补列与建表**同一个事务**：CREATE TABLE IF NOT EXISTS 对既有表不动 ⇒ 新增的
// 列只有靠补列才出现在旧库上；两步分开的话，「建表成功、补列失败」会留下一个
// 新代码写不进去的库。
func (s *Store) ensureSchema(ctx context.Context, ddl string) error {
	return s.exec().run(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, ddl); err != nil {
			return err
		}
		return ensureSnapshotVersionColumn(ctx, tx)
	})
}

// snapshotVersionColumn gak_snapshot 的版本位列名；与 schemaDDL 里那一列同名。
const snapshotVersionColumn = "schema_version"

// ensureSnapshotVersionColumn 给**旧库**的 gak_snapshot 补版本位列（幂等）。
//
// SQLite 没有 ADD COLUMN IF NOT EXISTS ⇒ 先查列清单再补。表不存在时直接返回：
// 注入的局部 DDL 可以不含这张表，没有表就没有可补的列。
//
// 默认值 0 = checkpoint 的「初版语义」（SchemaVersion 零值）⇒ 既有快照行读回
// 即初版，不需要一次性数据迁移。
func ensureSnapshotVersionColumn(ctx context.Context, tx *sql.Tx) error {
	var present int
	err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'gak_snapshot'`).
		Scan(&present)
	if err != nil {
		return errors.Wrap(err, "sqliteadapter: 读 gak_snapshot 表存在性失败")
	}
	if present == 0 {
		return nil
	}
	var has int
	err = tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('gak_snapshot') WHERE name = ?`,
		snapshotVersionColumn).Scan(&has)
	if err != nil {
		return errors.Wrap(err, "sqliteadapter: 读 gak_snapshot 列清单失败")
	}
	if has > 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx,
		`ALTER TABLE gak_snapshot ADD COLUMN `+snapshotVersionColumn+` INTEGER NOT NULL DEFAULT 0`); err != nil {
		return errors.Wrap(err, "sqliteadapter: gak_snapshot 补版本位列失败")
	}
	return nil
}
