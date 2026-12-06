// machine.go —— 远程执行机登记面（issue #67）的 PostgreSQL 参考实现。
//
// # 判据落库形态（与 pglease 的 DB 时钟租约纪律同源）
//
//   - **到期时刻由存储自己的时钟铸造**（可注入）：until = now + ttl。执行机
//     的本地时钟与存储的时钟可能对不上，跨网段时更不能假设一致——心跳租约
//     是跨节点共享的事实，时间源必须是数据库（与 BoardStore/EffectStore
//     同口径）。
//   - **在线判定用同一时钟**：until > now 即在线，过期未续 ⇒ 离线。判离线
//     不是「删除」：离线机器的登记行还在（labels/上限留档），只是不再被当
//     作活的接待对象——重新注册或一拍心跳即复活。
//   - **身份校验在触库之前**（pglease 同款 fail-fast）：空 id / 非正 ttl 在
//     本地拒绝——租约 ttl ≤ 0 落库那一刻就已过期，下一次判定立刻「离线」，
//     配置写错却表现为存储故障，比不校验更难查。
//   - **心跳只认已注册身份**：未注册身份的心跳显式报 ErrMachineNotFound，
//     不静默成功——身份被外部注销/清表后继续「心跳成功」会让执行机误以为
//     自己仍在线。
//
// # 边界（issue #67 第 3 条）
//
// 机器归属/分组/配额等业务语义不进框架：labels 是**中性标签位**（开放键，
// 本包只搬运 JSON、不解释语义），宿主凭它自行表达与消费归属/分组/配额。
package pgstore

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/runner"
	"github.com/yi-nology/goagent-kernel/scheduling"
)

// ErrMachineNotFound 心跳/查询指向未注册的执行机身份。
//
// 心跳侧它是**硬失败**（不静默成功）：身份被外部注销后继续心跳成功，等于
// 让执行机误以为自己仍在线。注销（Deregister）不受此限：注销是「确保不在」
// 的幂等动作，目标本就不在时幂等成功。
var ErrMachineNotFound = errors.New("pgstore: 执行机未注册")

// MachineInfo 执行机注册载荷（自报面）。
type MachineInfo struct {
	// Labels 中性标签位（开放键：框架只搬运不解释语义）。机器归属/分组/
	// 配额等业务语义由宿主凭这对键值自行表达与消费。
	Labels map[string]string
	// MaxConcurrent 并发上限自报（如实声明纪律：上报的容量必须与执行侧的
	// 实际上限同源——执行槽按它起，调度方按它读）。
	MaxConcurrent int
	// Descriptor 类型化能力声明（K-05 runner.Descriptor；nil = 未声明，
	// 保持旧行为）。ID 为空时补成执行机身份；非空且与身份不一致即拒。
	Descriptor *runner.Descriptor
}

// Machine 一台执行机的登记快照。
type Machine struct {
	// ID 执行机身份（注册/心跳/任务认领用同一身份：任务行的 owner 字段
	// 直接对应到机器）。
	ID string
	// Labels 中性标签位（开放键，框架不解释语义）。
	Labels map[string]string
	// MaxConcurrent 自报并发上限（0 = 未声明/不限——框架不解读业务含义，
	// 只如实呈现）。
	MaxConcurrent int
	// InFlight 自报在途负载（最近一次心跳报的数；执行机心跳周期决定它的
	// 新鲜度——这是「最近自报」不是「实时真值」）。
	InFlight int
	// Until 心跳租约到期时刻（存储时钟铸造）。
	Until time.Time
	// Online 是否在线（Until > 存储当前时刻；判定与铸造同一时钟）。
	Online bool
	// Descriptor 类型化能力声明（注册时自报；nil = 未声明）。
	Descriptor *runner.Descriptor
}

// MachineStore 执行机登记面的 PG 参考实现。
//
// 生命周期: Experimental（v0.11.0 起）——随远程执行机接待缝（issue #67）
// 演进，不承诺兼容。
type MachineStore struct {
	pool *pgxpool.Pool

	mu  sync.Mutex
	now func() time.Time
}

// NewMachineStore 构造执行机登记面。
//
// 默认（未注入）不读进程本地时钟：租约到期与在线判定走数据库
// clock_timestamp——跨网段的存活事实，时间源必须是数据库。
func NewMachineStore(pool *pgxpool.Pool) *MachineStore {
	return &MachineStore{pool: pool, now: nil}
}

// UseClock 注入时钟（契约套件用；与 BoardStore.UseClock 同款）。
func (m *MachineStore) UseClock(now func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now != nil {
		m.now = now
	}
}

// nowIn 事务内的当前时刻：注入（契约套件）→ 注入值；否则读数据库
// clock_timestamp。
func (m *MachineStore) nowIn(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	m.mu.Lock()
	injected := m.now
	m.mu.Unlock()
	if injected != nil {
		return injected(), nil
	}
	var t time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t); err != nil {
		return time.Time{}, errors.Wrap(err, "pgstore: 读数据库时间失败")
	}
	return t, nil
}

// now 当前时刻（读面用）：注入值或数据库 clock_timestamp。
func (m *MachineStore) nowAt(ctx context.Context) (time.Time, error) {
	m.mu.Lock()
	injected := m.now
	m.mu.Unlock()
	if injected != nil {
		return injected(), nil
	}
	var t time.Time
	if err := m.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t); err != nil {
		return time.Time{}, errors.Wrap(err, "pgstore: 读数据库时间失败")
	}
	return t, nil
}

// validateTTL 非正 ttl 必须在触库之前拒绝（pglease 同款）：until 由
// now + ttl 算出，ttl ≤ 0 落库那一刻就已过期。
func validateTTL(ttl time.Duration) error {
	if ttl <= 0 {
		return errors.New("pgstore: 心跳租约 ttl 必须 > 0")
	}
	return nil
}

// validateID 空 id 在触库之前拒绝（pglease 同款）：id 是登记面的身份一半。
func validateID(id string) error {
	if id == "" {
		return errors.New("pgstore: 执行机身份 id 不能为空")
	}
	return nil
}

// Register 注册一台执行机（幂等 UPSERT；重注册 = 复活 + 覆盖自报面）。
//
//   - 新 id      ⇒ 插入登记行（在线：until = now + ttl）；
//   - 已有同 id ⇒ 覆盖 labels / 并发上限并续期，负载清零（重注册是新一轮
//     会话：执行侧此时还没有在途任务，心跳随后会报真实负载）。
func (m *MachineStore) Register(ctx context.Context, id string, info MachineInfo, ttl time.Duration) error {
	if err := validateID(id); err != nil {
		return err
	}
	if err := validateTTL(ttl); err != nil {
		return err
	}
	raw, err := marshalLabels(info.Labels)
	if err != nil {
		return errors.Wrap(err, "pgstore: 执行机标签序列化失败", "machine", id)
	}
	descRaw, err := marshalDescriptor(id, info.Descriptor)
	if err != nil {
		return err
	}
	return runTx(ctx, m.pool, func(tx pgx.Tx) error {
		// 到期时刻由存储自己的时钟算（可注入）——不在 SQL 里取 now 的原因：
		// 注入时钟的契约套件要能整拍推进时间，两条路径必须同一处出时刻。
		now, err := m.nowIn(ctx, tx)
		if err != nil {
			return err
		}
		until := now.Add(ttl)
		_, err = tx.Exec(ctx,
			`INSERT INTO pgref_machine (id, labels, max_conc, inflight, until, seq, descriptor)
			 VALUES ($1, $2, $3, 0, $4, 1, $5)
			 ON CONFLICT (id) DO UPDATE SET
			     labels = EXCLUDED.labels,
			     max_conc = EXCLUDED.max_conc,
			     inflight = 0,
			     until = EXCLUDED.until,
			     descriptor = EXCLUDED.descriptor,
			     seq = pgref_machine.seq + 1`,
			id, raw, info.MaxConcurrent, until, descRaw)
		if err != nil {
			return errors.Wrap(err, "pgstore: 注册执行机失败", "machine", id)
		}
		return nil
	})
}

// Heartbeat 一拍心跳：续期 + 负载自报。
//
// inFlight 是执行机**数出来的**在途数（如实声明：上报猜的负载等于没报）。
// 未注册身份显式报 ErrMachineNotFound（见哨兵注释）。
func (m *MachineStore) Heartbeat(ctx context.Context, id string, inFlight int, ttl time.Duration) error {
	if err := validateID(id); err != nil {
		return err
	}
	if err := validateTTL(ttl); err != nil {
		return err
	}
	return runTx(ctx, m.pool, func(tx pgx.Tx) error {
		now, err := m.nowIn(ctx, tx)
		if err != nil {
			return err
		}
		until := now.Add(ttl)
		tag, err := tx.Exec(ctx,
			`UPDATE pgref_machine SET inflight = $2, until = $3, seq = seq + 1 WHERE id = $1`,
			id, inFlight, until)
		if err != nil {
			return errors.Wrap(err, "pgstore: 心跳写回失败", "machine", id)
		}
		if tag.RowsAffected() == 0 {
			return errors.Wrap(ErrMachineNotFound, "心跳指向未注册身份", "machine", id)
		}
		return nil
	})
}

// Deregister 注销执行机（幂等）：确保不在——目标本就不在时幂等成功。
//
// 优雅收尾走显式注销（即时离线）；没来得及注销就崩了的执行机由 TTL 到点
// 判离线（这正是 TTL 纪律存在的理由）。
func (m *MachineStore) Deregister(ctx context.Context, id string) error {
	if err := validateID(id); err != nil {
		return err
	}
	_, err := m.pool.Exec(ctx, `DELETE FROM pgref_machine WHERE id = $1`, id)
	if err != nil {
		return errors.Wrap(err, "pgstore: 注销执行机失败", "machine", id)
	}
	return nil
}

// List 全部执行机的登记快照（在线判定用存储时钟）。
func (m *MachineStore) List(ctx context.Context) ([]Machine, error) {
	now, err := m.nowAt(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := m.pool.Query(ctx,
		`SELECT id, labels, max_conc, inflight, until, descriptor FROM pgref_machine ORDER BY id`)
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 读执行机清单失败")
	}
	defer rows.Close()
	var out []Machine
	for rows.Next() {
		mc, err := scanMachine(rows, now)
		if err != nil {
			return nil, err
		}
		out = append(out, mc)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 读执行机清单失败")
	}
	return out, nil
}

// Get 单台执行机的登记快照；未注册报 ErrMachineNotFound。
func (m *MachineStore) Get(ctx context.Context, id string) (Machine, error) {
	if err := validateID(id); err != nil {
		return Machine{}, err
	}
	now, err := m.nowAt(ctx)
	if err != nil {
		return Machine{}, err
	}
	r := m.pool.QueryRow(ctx,
		`SELECT id, labels, max_conc, inflight, until, descriptor FROM pgref_machine WHERE id = $1`, id)
	mc, err := scanMachine(r, now)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Machine{}, errors.Wrap(ErrMachineNotFound, "执行机不存在", "machine", id)
		}
		return Machine{}, errors.Wrap(err, "pgstore: 读执行机失败", "machine", id)
	}
	return mc, nil
}

// marshalDescriptor 校验并序列化能力声明；nil = SQL NULL（未声明）。
func marshalDescriptor(id string, desc *runner.Descriptor) (any, error) {
	if desc == nil {
		return nil, nil
	}
	d := *desc
	if d.ID == "" {
		d.ID = id
	}
	if d.ID != id {
		return nil, errors.Newf("pgstore: 执行机 %s 的能力声明 ID 是 %q（必须与执行机身份一致）", id, d.ID)
	}
	if err := d.Validate(); err != nil {
		return nil, errors.Wrap(err, "pgstore: 执行机能力声明不合法", "machine", id)
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, errors.Wrap(err, "pgstore: 执行机能力声明序列化失败", "machine", id)
	}
	return raw, nil
}

// Select 在**在线且声明了能力**的执行机里做确定性选择（K-05 runner.Select）。
//
// 可用量口径：Slots = max_conc - inflight（下限 0）；CPU/Memory 用声明容量
// （当前没有实时利用率上报，容量是唯一可判上限，注释写明这是近似）。调用方
// 需要更精确的可用量时，先用 List 取快照自行调 runner.Select。
//
// 没有在线候选/能力不匹配/隔离不足/配额不足/亲和冲突时返回 runner.ErrNoCandidate
// （错误里带每个候选的拒绝原因）。
func (m *MachineStore) Select(ctx context.Context, req runner.Requirements) (Machine, error) {
	machines, err := m.List(ctx)
	if err != nil {
		return Machine{}, err
	}
	byID := make(map[string]Machine, len(machines))
	descs := make([]runner.Descriptor, 0, len(machines))
	for _, mc := range machines {
		if !mc.Online || mc.Descriptor == nil {
			continue
		}
		byID[mc.ID] = mc
		descs = append(descs, *mc.Descriptor)
	}
	if len(descs) == 0 {
		return Machine{}, errors.Wrap(runner.ErrNoCandidate,
			"pgstore: 没有在线且声明了能力的执行机")
	}
	chosen, err := runner.Select(req, descs, func(d runner.Descriptor) runner.Resources {
		return machineAvailable(byID[d.ID], d)
	})
	if err != nil {
		return Machine{}, errors.Wrap(err, "pgstore: 执行机选择失败")
	}
	return byID[chosen.ID], nil
}

// FairSelection 加权公平选择输入：权重表 + 已有服务计数（宿主持久化）。
type FairSelection struct {
	// Weights 机器 ID → 权重（缺省 1；非正权重由 FairPicker 拒绝）。
	Weights map[string]int
	// Served 机器 ID → 已服务次数（缺省 0）。
	Served map[string]uint64
}

// FairPick 一次加权公平选择：选中的机器 + 可继续 Record 的 Picker。
//
// 调用方在实际派发后应 `pick.Picker.Record(pick.Machine.ID)`（选中不等于
// 已消费：探活后放弃是合法的）。Served 的持久化归宿主（多副本共享同一份
// 计数才能跨副本公平）。
type FairPick struct {
	Machine Machine
	Picker  *scheduling.FairPicker
}

// SelectFair 在可行执行机里按加权公平（scheduling.FairPicker）选一台。
//
// 可行性判据与 Select 同一份（runner.Match：能力/隔离/配额/亲和）；公平
// 只在**可行集**内比较 served/weight 最小者，平局按 ID 字典序。没有可行
// 机器时返回 runner.ErrNoCandidate（带每个候选的拒绝原因）。
func (m *MachineStore) SelectFair(ctx context.Context, req runner.Requirements, fair FairSelection) (FairPick, error) {
	machines, err := m.List(ctx)
	if err != nil {
		return FairPick{}, err
	}
	byID := make(map[string]Machine, len(machines))
	weights := make(map[string]int, len(machines))
	var reasons []string
	for _, mc := range machines {
		if !mc.Online || mc.Descriptor == nil {
			continue
		}
		verdict, merr := runner.Match(*mc.Descriptor, req, machineAvailable(mc, *mc.Descriptor))
		if merr != nil {
			return FairPick{}, errors.Wrap(merr, "pgstore: 执行机匹配失败", "machine", mc.ID)
		}
		if !verdict.OK {
			parts := make([]string, 0, len(verdict.Mismatches))
			for _, mm := range verdict.Mismatches {
				parts = append(parts, string(mm.Kind)+": "+mm.Detail)
			}
			reasons = append(reasons, mc.ID+"（"+strings.Join(parts, "; ")+"）")
			continue
		}
		byID[mc.ID] = mc
		w, ok := fair.Weights[mc.ID]
		if !ok {
			w = 1
		}
		weights[mc.ID] = w
	}
	if len(byID) == 0 {
		return FairPick{}, errors.Wrap(runner.ErrNoCandidate,
			"pgstore: 没有满足要求的执行机（"+strings.Join(reasons, "; ")+"）")
	}
	picker, err := scheduling.NewFairPickerWithServed(weights, fair.Served)
	if err != nil {
		return FairPick{}, errors.Wrap(err, "pgstore: 公平选择器装配失败")
	}
	id := picker.Pick()
	return FairPick{Machine: byID[id], Picker: picker}, nil
}

// machineAvailable 执行机当前可用量：Slots 扣在途；CPU/Memory 用声明容量
// （没有实时利用率上报，容量是唯一可判上限——注释写明这是近似）。
func machineAvailable(mc Machine, d runner.Descriptor) runner.Resources {
	slots := mc.MaxConcurrent - mc.InFlight
	if slots < 0 {
		slots = 0
	}
	return runner.Resources{
		CPU:         d.Capacity.CPU,
		MemoryBytes: d.Capacity.MemoryBytes,
		Slots:       slots,
	}
}

// scanMachine 行 → 快照值类型（在线判定由调用方给定时钟算：判定与铸造
// 同一时钟，pglease 同款纪律）。
func scanMachine(row pgx.Row, now time.Time) (Machine, error) {
	var (
		mc      Machine
		raw     []byte
		descRaw []byte
		mcUntil time.Time
	)
	if err := row.Scan(&mc.ID, &raw, &mc.MaxConcurrent, &mc.InFlight, &mcUntil, &descRaw); err != nil {
		return Machine{}, err
	}
	if len(descRaw) > 0 {
		var desc runner.Descriptor
		if err := json.Unmarshal(descRaw, &desc); err != nil {
			return Machine{}, errors.Wrap(err, "pgstore: 执行机能力声明解析失败", "machine", mc.ID)
		}
		if err := desc.Validate(); err != nil {
			return Machine{}, errors.Wrap(err, "pgstore: 执行机能力声明不合法", "machine", mc.ID)
		}
		mc.Descriptor = &desc
	}
	labels, err := unmarshalLabels(raw)
	if err != nil {
		return Machine{}, errors.Wrap(err, "pgstore: 执行机标签解析失败", "machine", mc.ID)
	}
	mc.Labels = labels
	mc.Until = mcUntil
	mc.Online = mcUntil.After(now)
	return mc, nil
}

// marshalLabels 标签 → JSONB 文本（nil = 空对象，不是 NULL——列上有
// NOT NULL，且「无标签」与「标签缺失」不该是两种存储形态）。
func marshalLabels(labels map[string]string) (string, error) {
	if labels == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(labels)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// unmarshalLabels JSONB 文本 → 标签（空对象 → nil map：与 marshal 对偶）。
func unmarshalLabels(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var labels map[string]string
	if err := json.Unmarshal(raw, &labels); err != nil {
		return nil, err
	}
	if labels == nil {
		return nil, nil
	}
	return labels, nil
}
