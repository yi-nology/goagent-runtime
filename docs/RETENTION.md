# 执行历史保留与归档判据

> 面向宿主与维护者：**哪些行可以搬走、什么时候搬走、搬走之后还能不能查**。
> 本文写的是**判据**，不是愿望：每条判据都给出具体字段与判定条件，并指向
> 仓内真实存在的实现与用例（判据能被机判，才不会被"靠自觉"顶替）。

## 1. 范围

三类面（宿主执行历史在 PostgreSQL 参考实现里的落点）：

| 面 | 表 | 判据一句话 |
|---|---|---|
| 事件 | `pgref_event` | 会话终态后 N 天可归档 |
| 快照 | `pgref_snapshot` | 终态后随会话归档 |
| 任务行 | `pgref_board_task` | 终态后 N 天可清理 |

产物（artifact）面另有一套判据（血缘感知），见 §5。

不在本文范围：事件**流**的实时投递语义（那是 kernel `eventbus` 的无空洞推进
契约，归 `pgstore/event.go`）、执行机登记（`pgref_machine` 的 TTL 判离线，
不是历史面）。

## 2. 判定字段（判据的原料）

| 字段 | 来源 | 含义 |
|---|---|---|
| `pgref_event.tenant` / `id` | 事件面 | 租户与事件序号（事件面游标 = `id`） |
| `pgref_event.session_id` | 事件面 | 会话标识（会话终态判定的入口） |
| `pgref_event.payload->>'run_id'` | 事件面 | 事件所属运行（会话 → 运行的映射） |
| `pgref_event.occurred_at` | 事件面 | 事件发生时刻（数据库时钟） |
| `pgref_snapshot.run_id` / `status` / `updated_at` | 快照面 | 运行的编排状态与末次写入时刻 |
| `pgref_run.id` / `status` | 控制面 | 运行的终态状态 |
| `pgref_board_task.state` / `run_id` / `updated_at` | 任务面 | 任务状态、所属运行、末次写入时刻 |

`updated_at` 两列由本轮新增的幂等迁移补齐（`pgstore/schema.go`）：旧行迁移
时取迁移时刻 ⇒ 旧行**不会**被立刻判为过期（方向安全：从严）。

## 3. 三类面的保留判据（可机械执行）

「终态」与「终态时刻」由宿主装配期给定的判定面给出（`TerminalJudge`）——
**存储面不发明第二套终态词表**。缺省实现 `PGStatusJudge` 的口径：

- 运行状态：`pgref_run.status`（无行时回退 `pgref_snapshot.status`）；
- 状态 ∈ 终态集 ⇒ 终态（终态集由宿主给，例：`succeeded` / `failed` /
  `cancelled` / `timed_out`）；
- 终态时刻：`pgref_snapshot.updated_at`；无快照行时回退该运行最后一条事件的
  `occurred_at`；两者都拿不到 ⇒ **终态时刻未知**；
- 会话终态 ⟺ 该会话的全部运行（由 `payload->>'run_id'` 去重得到）都终态。

### 3.1 事件面：会话终态后 N 天可归档

一行事件 `E` 可归档 ⟺ 下面五条**同时**成立：

1. `E.id` ≤ **安全压缩点**（§4.3）——未消费完的窗口不动；
2. `E.id` ≤ **归档游标**——已经导出过（归档桶与墓碑里都有）；
3. `E.session_id` 的会话**已终态**（判定面结论）；
4. 该会话的终态时刻**已知**（未知 ⇒ 保留期无从起算 ⇒ 不归档）；
5. `终态时刻 + EventRetention ≤ now`（`now` = 数据库时钟）。

第 4 条是 fail-closed 的关键：终态时刻拿不到不是「就当现在」，是「判据不成立」。

### 3.2 快照面：终态后随会话归档

一行快照 `S` 可归档 ⟺：

1. `S.run_id` ≤ **归档游标**（已导出）；
2. `S.run_id` 的运行**已终态**（判定面结论）；
3. 终态时刻**已知**；
4. `终态时刻 + SnapshotRetention ≤ now`。

「随会话归档」的含义：快照面与事件面是同一会话的两半，事件被归档后快照才
可能被归档；快照被清走后该运行**不可再续跑**（那是归档的定义，不是故障）。

### 3.3 任务行：终态后 N 天可清理

一行任务 `T` 可清理 ⟺：

1. `T.state = 'done'`（done 是唯一终态——与 kernel `taskboard.State` 一致）；
2. `T.id` ≤ **归档游标**（已导出）；
3. `T.run_id` 为空，**或** `T.run_id` 的运行**已终态**（活跃运行 ⇒ 一行都不清）；
4. `T.updated_at + TaskRetention ≤ now`（从该行末次写入时刻起算——任务进入
   终态的那一刻）。

第 3 条是"清理不破坏活跃运行"的机械落点：任务自己 done 了，但它所属的运行
还在跑 ⇒ 不能删（删了运行就少了一张任务牌）。

## 4. 归档出口的机械口径

实现：`pgstore/archive.go`（出口）+ `pgstore/schema.go`（表与索引）。

### 4.1 游标（与 eventbus 游标纪律同款）

| 面 | 游标列 | 语义 |
|---|---|---|
| 事件 | `pgref_archive_cursor.cursor_pos` | 数值游标 = 已导出的最大事件 id |
| 快照 / 任务 | `pgref_archive_cursor.cursor_key` | 键游标 = 已导出的最大主键（字典序） |

- 持久化在 `pgref_archive_cursor`，行键 = 面 + 租户（每租户一条独立流）；
- **单调不减**：推进用 `GREATEST` 吸收回退写；
- 两个游标分列：数值与字典序混在一列会让 `GREATEST` 的比较语义错位
  （字典序下 `'9' > '10'` ⇒ 游标会倒退）。

**清理进度游标**（与导出游标同一行的 `cleanup_pos` / `cleanup_key` 两列，runtime#260）：

- 记录清理**扫到哪一行**（事件面 = 事件 id；快照 / 任务面 = 主键），与导出
  游标分列——导出游标是「导出到哪」的单向水位，清理进度是「本轮扫到哪」的
  滚动位置；
- 取批 = keyset 窗口（`进度游标 < 键 ≤ 导出上界`，事件面还要 ≤ 安全压缩点）
  `ORDER BY 键 LIMIT BatchSize`；
- **不单调**：一轮扫 `BatchSize` 行，扫到窗口末尾（进度游标之后取不到行）就
  绕回队头重扫——队头一批暂时清不了的行（活跃运行、终态时刻未知、未到保留期）
  只会让轮次多转几圈，不会把其后已超期的行永久挡住；
- 本批一行都没清掉时进度游标照样前进；读写都不用 `GREATEST`（会吸收绕回写
  ⇒ 队头阻塞复发）。

### 4.2 批次与幂等

- 单批条数 =`BatchSize`（缺省 100），按游标 `ORDER BY` 取；
- 导出顺序：写归档桶 → 落墓碑 + 推进游标（同一事务）；
- 幂等键 = 面 + 租户 + 行主键（长度前缀 ⇒ 拼不出同一个键）；**归档桶按 Key
  覆盖写**（同一 Key 重复写必须得到同一结果）；
- 墓碑表主键 = (面, Key) ⇒ 重跑不产生重复墓碑；
- ⇒ **重跑可重跑**：导出重跑写同样的 Key，清理重跑不再命中已删的行。

### 4.3 安全压缩点（事件面专用）

事件流是「无空洞推进」的流：删掉还没被消费完的帧 ⇒ 订阅侧**静默丢帧**。⇒
事件行的清理必须落在**安全压缩点**之下。

- 缺省实现 `PGCompactGuard`：`min(pgref_tail_cursor.cursor_pos)`（所有尾随
  消费者的最小游标）；
- **没有登记任何消费者 ⇒ 无安全点 ⇒ 事件行一行都不清**（fail-closed：宁可留，
  不可静默丢帧）；
- 宿主可换实现（`CompactGuard` 接口）。

## 5. 血缘感知的产物 GC 判据

### 5.1 判据

**产物可回收 ⟺ 引用它的运行/会话全部终态且已归档。**

实现：`artifactstore/gc.go`（判据 + 可达性检查参考实现）。

### 5.2 为什么必须看血缘

产物之间有依赖（A 是 B 的输入）。只判「谁引用了 A」不够：B 还活着时把 A
删掉，B 的输入引用就指向了不存在的产物（悬空引用）⇒ 复算不出「B 是拿哪个
输入算出来的」。⇒ 可达性检查沿血缘**向下游走**：A 的下游闭包里若还有活着的
产物，A 就不能回收。

### 5.3 可达性检查的机械步骤

对产物 A：

1. 读持有者集合（`Holders`）：读不出来 ⇒ **fail-closed**（不可回收）；
2. 持有者非终态 ⇒ 拒（`holder-not-terminal`）；
3. 持有者终态但未归档 ⇒ 拒（`holder-not-archived`）；
4. 持有者为空 ⇒ 从严策略下拒（`no-holder`：判据无从证明）；
5. 沿 `Derived` 展开下游闭包：
   - 下游不在产物全集里 ⇒ **悬空引用** ⇒ fail-closed（`dangling-reference`）；
   - 下游不可回收（还活着）⇒ 拒（`downstream-alive`）；
   - 血缘成环 ⇒ fail-closed（不许无限递归）。

血缘读面已经就绪：`artifactstore.Store` 的 `Lineage`（生产者 + 输入引用）
与 `Derived`（直接下游），登记随写入落库（见 `artifactstore/store.go`）。

### 5.4 删除形态：墓碑 / 归档桶，不物理消失

- 参考实现：`artifactstore/localfs/localfs.go` 的 `Tombstone`（登记信息搬进
  墓碑区并留墓碑标记，内容字节被回收；`TombstoneRecord` 仍可回查登记信息）；
- 墓碑化之后，读面**不假装还在**：`Get` / `Stat` 报 `ErrNotFound`；
- 宿主若要留字节副本，把内容搬进自己的归档桶即可（墓碑面是接口，不锁实现）。

## 6. 默认不开启

- 归档出口由宿主**显式装配**（`pgstore.NewArchiver` + 周期调用 `Run`）；
  未装配 ⇒ 没有任何表被写、没有一行被删（全仓行为逐字不变）；
- 未装配终态判定面 ⇒ 清理**拒判**（返回错误），不是"就当都还活着"也不是
  "就当都死了"；
- 未装配安全压缩点 ⇒ 事件行一行都不清（fail-closed）。

## 7. 判据在哪里被机判

| 判据 | 用例 |
|---|---|
| 导出幂等 / 重跑不重复 | `pgstore/archive_test.go` 的 `TestArchiveExportIdempotent` / `TestArchiveRerunNoDuplicate` |
| 清理不破坏活跃运行 | `pgstore/archive_test.go` 的 `TestArchiveCleanupKeepsActiveRun` / `TestArchiveTaskRowsCleanup` |
| 清理进度不被队头阻塞（活跃/未到期行占满整批 ⇒ 其后超期行仍被清） | `pgstore/archive_test.go` 的 `TestArchiveCleanupBlockedHeadDoesNotStall` / `pgstore/archive_cleanup_scan_test.go` 的 `TestCleanupScanRoundRobinCoversAllRows` |
| 归档载荷 JSON 转义（标题含引号/反斜杠/换行/控制字符） | `pgstore/archive_encode_test.go` 的 `TestArchiveEncodeRowsEscapeJSON` |
| 对账可回查（墓碑留内容） | `pgstore/archive_test.go` 的 `TestArchiveCleanupKeepsActiveRun` |
| 读面降级不假成功 | `pgstore/archive_test.go` 的 `TestArchiveDegradesReadFace` |
| 缺省不开启 / fail-closed | `pgstore/archive_test.go` 的 `TestArchiveNotEnabledByDefault` / `TestArchiveFailClosedWithoutJudge` / `TestArchiveWithoutCompactGuardKeepsEvents` |
| GC 判据（下游未终结拒 / 全终态可回收 / 悬空 fail-closed） | `artifactstore/gc_test.go` |
| 墓碑化后读面与回查 | `artifactstore/localfs/localfs_test.go` 的 `TestTombstoneKeepsRecordButRecyclesContent` |

真 PG 用例的起法：`GAK_PGREF_DSN` 指向一个可连的 PostgreSQL（见
`pgstore/pg_test.go` 的跳过信息）；无该环境变量时用例**显式 skip**，不伪造
结果。

## 8. 已知边界（本轮未覆盖）

- **多租户归档**：出口按租户逐个装配（`WithTenant`），租户各自的游标与墓碑
  独立；本轮用例只跑默认（空租户）布局。
- **集群面**：归档出口本身没有多副本协调（两个副本同时跑 `Run` 时，靠游标行
  的行锁与墓碑主键去重兜底，重复导出的 Key 相同 ⇒ 归档桶覆盖写无害）；本轮
  未做并发归档的专项用例。
- **产物 GC 的装配面**：判据在 `artifactstore` 包内，但「产物 → 持有者集合」
  的映射由宿主提供（框架不发明业务归属）；本轮只提供判据与参考实现，未提供
  端到端的装配入口。
