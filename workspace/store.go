package workspace

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
)

// Record 一个工作区的持久登记：身份 + 当前环境指纹 + 当前修订 + 租约 + 快照。
//
// 记录是**跨副本的唯一真相**：驻留环境在引擎侧可能被重建/收场，记录里的
// 指纹与修订仍然决定「这个 ID 属于什么环境、谁有权写、快照是哪一版」。
type Record struct {
	// Spec 创建声明（归一化后的 TTL/复用策略）。凭证只有引用，没有解析值。
	Spec Spec
	// Ref 工作区的不可变身份（ID + 作用域 + 归属）。
	Ref artifact.WorkspaceRef
	// Fingerprint 环境指纹（复用命中判据，见 Spec.Fingerprint）。
	Fingerprint artifact.Digest
	// Revision 当前修订：初始摘要 = 环境指纹；每次 Snapshot 递增代次并把
	// 摘要换成清单总摘要。
	Revision artifact.WorkspaceRevision
	// Generation 记录代次（每次写 +1；Attach 要求调用方给出这一代）。
	Generation uint64
	// SessionID 后端侧驻留对象标识（销毁后清空）。
	SessionID string
	// LeaseExecutor 当前租约持有者（可写作用域的唯一执行体）。
	LeaseExecutor string
	// LeaseUntil 租约到期时间；到期后按复用策略决定能否接管。
	LeaseUntil time.Time
	// CreatedAt 记录创建时间（新化身会重置）。
	CreatedAt time.Time
	// UpdatedAt 最近一次记录写入时间。
	UpdatedAt time.Time
	// ExpiresAt 记录存活到点（Manager.GC 的回收判据）。
	ExpiresAt time.Time
	// Destroyed 已销毁（保留墓碑：Destroy 幂等与审计都靠它）。
	Destroyed bool
	// Manifest 最近一次快照的清单（没有快照过则为 nil）。
	Manifest *artifact.Manifest
}

// Validate 判记录是否自洽（存储实现落库前必须调用）。
func (r Record) Validate() error {
	if err := r.Spec.Validate(); err != nil {
		return err
	}
	if r.Generation == 0 {
		return errors.Wrap(ErrCorruptRecord, "workspace: 记录缺代次（0 不是一次真实写入）")
	}
	if err := r.Ref.Validate(); err != nil {
		return errors.Wrap(ErrCorruptRecord, "workspace: "+err.Error())
	}
	if r.Ref != r.Spec.ref() {
		// 不打印 Spec：Env 虽声明为非机密，错误文案仍不应整份倾倒声明。
		return errors.Wrap(ErrCorruptRecord, "workspace: 记录身份与声明不一致")
	}
	if err := r.Revision.Validate(); err != nil {
		return errors.Wrap(ErrCorruptRecord, "workspace: "+err.Error())
	}
	if r.Revision.Workspace != r.Ref {
		return errors.Wrap(ErrCorruptRecord, "workspace: 修订身份与工作区身份不一致")
	}
	if err := r.Fingerprint.Validate(); err != nil {
		return errors.Wrap(ErrCorruptRecord, "workspace: 记录指纹")
	}
	want, err := r.Spec.Fingerprint()
	if err != nil {
		return err
	}
	if !want.Equal(r.Fingerprint) {
		return errors.Wrap(ErrCorruptRecord, fmt.Sprintf(
			"workspace: 记录指纹与声明不一致（记录 %s，声明 %s）", r.Fingerprint, want))
	}
	if !r.Destroyed && strings.TrimSpace(r.SessionID) == "" {
		return errors.Wrap(ErrCorruptRecord, "workspace: 活动记录缺会话标识")
	}
	if r.CreatedAt.IsZero() || r.UpdatedAt.IsZero() {
		return errors.Wrap(ErrCorruptRecord, "workspace: 记录缺时间戳")
	}
	if !r.Destroyed && !r.ExpiresAt.After(r.CreatedAt) {
		return errors.Wrap(ErrCorruptRecord, "workspace: 活动记录的到期时间不晚于创建时间")
	}
	if r.Manifest != nil {
		if err := r.Manifest.Validate(); err != nil {
			return errors.Wrap(ErrCorruptRecord, "workspace: 记录里的快照清单不合法: "+err.Error())
		}
		if !r.Manifest.Digest.Equal(r.Revision.Digest) {
			return errors.Wrap(ErrCorruptRecord, "workspace: 快照清单摘要与修订摘要不一致")
		}
	}
	return nil
}

// StoreView 一次存储视图：单调版本号 + 全部记录（按 ID 排序）。
//
// 版本号用于跨工作区的原子判据：可写区冲突检查与记录写入必须是「同一视图
// 上判、同一版本上写」。只按记录代次 CAS 不够——两个**不同** ID 的隔离可写
// 工作区可以各自 CAS 成功，而它们的可写区重叠。
type StoreView struct {
	// Version 存储版本（每次写入 +1）。
	Version uint64
	// Records 全部记录（含已销毁墓碑）。
	Records []Record
}

// Store 工作区记录的持久面（参考实现 MemStore 在下方；宿主可接 PG/SQLite）。
//
// 判据：
//   - View 返回的 Version 必须单调递增；CAS 只有在 expectedVersion 仍等于
//     当前版本、且目标记录仍处于 expectedGeneration 时才成功；
//   - expectedGeneration == 0 表示「必须不存在」；否则记录必须存在且代次
//     相等；
//   - 成功写入后 Version 必须 +1（跨工作区冲突检查靠它线性化）；
//   - 所有返回的记录必须是深拷贝（调用方改不动存储内部状态）。
type Store interface {
	// Load 读一条记录及其存储版本；不存在返回 ErrNotFound。
	Load(ctx context.Context, id string) (Record, uint64, error)
	// View 读全量视图（判可写区冲突用）。
	View(ctx context.Context) (StoreView, error)
	// CAS 在「存储版本 + 记录代次」双条件成立时写入 next，返回新版本。
	CAS(ctx context.Context, expectedVersion, expectedGeneration uint64, next Record) (uint64, error)
}

// MemStore 进程内参考实现（单机/测试用；多副本请用共享存储实现同一契约）。
type MemStore struct {
	mu      sync.Mutex
	version uint64
	records map[string]Record
}

// NewMemStore 建一个空的进程内存储。
func NewMemStore() *MemStore {
	return &MemStore{records: make(map[string]Record)}
}

// Load 实现 Store。
func (s *MemStore) Load(ctx context.Context, id string) (Record, uint64, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[id]
	if !ok {
		return Record{}, s.version, ErrNotFound
	}
	return cloneRecord(rec), s.version, nil
}

// View 实现 Store。
func (s *MemStore) View(ctx context.Context) (StoreView, error) {
	if err := ctx.Err(); err != nil {
		return StoreView{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.records))
	for id := range s.records {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := StoreView{Version: s.version, Records: make([]Record, 0, len(ids))}
	for _, id := range ids {
		out.Records = append(out.Records, cloneRecord(s.records[id]))
	}
	return out, nil
}

// CAS 实现 Store。
func (s *MemStore) CAS(ctx context.Context, expectedVersion, expectedGeneration uint64, next Record) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := next.Validate(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if expectedVersion != s.version {
		return 0, errors.Wrap(ErrStale, fmt.Sprintf(
			"workspace: 存储版本已变化（期望 %d，当前 %d）", expectedVersion, s.version))
	}
	if next.Generation != expectedGeneration+1 {
		return 0, errors.Wrap(ErrCorruptRecord, fmt.Sprintf(
			"workspace: 新代次必须是旧代次 +1（旧 %d，新 %d）", expectedGeneration, next.Generation))
	}
	current, exists := s.records[next.Spec.ID]
	switch {
	case expectedGeneration == 0:
		if exists {
			return 0, errors.Wrap(ErrStale, fmt.Sprintf(
				"workspace: 工作区 %q 已存在（创建条件不成立）", next.Spec.ID))
		}
	case !exists:
		return 0, errors.Wrap(ErrStale, fmt.Sprintf(
			"workspace: 工作区 %q 不存在（更新条件不成立）", next.Spec.ID))
	case current.Generation != expectedGeneration:
		return 0, errors.Wrap(ErrStale, fmt.Sprintf(
			"workspace: 工作区 %q 的记录代次已变化（期望 %d，当前 %d）",
			next.Spec.ID, expectedGeneration, current.Generation))
	}
	s.records[next.Spec.ID] = cloneRecord(next)
	s.version++
	return s.version, nil
}

// cloneRecord 深拷贝记录（切片与清单不共享）。
func cloneRecord(r Record) Record {
	r.Spec = r.Spec.clone()
	if r.Manifest != nil {
		m := *r.Manifest
		m.Entries = slices.Clone(m.Entries)
		r.Manifest = &m
	}
	return r
}

// clone 深拷贝声明里的全部切片。
func (s Spec) clone() Spec {
	s.Env = slices.Clone(s.Env)
	s.Mounts = slices.Clone(s.Mounts)
	s.Credentials = slices.Clone(s.Credentials)
	s.Network.Allow = slices.Clone(s.Network.Allow)
	s.Writable = slices.Clone(s.Writable)
	s.ReadOnly = slices.Clone(s.ReadOnly)
	return s
}
