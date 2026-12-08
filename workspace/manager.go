package workspace

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/artifact"
	kernelbackend "github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/worktree"

	"github.com/yi-nology/goagent-runtime/containerbackend"
)

// casRetries 跨副本 CAS 竞争的有限重试次数（不是忙等：每次重试都重新读视图，
// 条件变化会以明确哨兵返回）。
const casRetries = 4

// casRetryCfg 工作区 CAS 竞争统一重试口径（只对 ErrStale 重试、零退避、ctx 感知）。
var casRetryCfg = retry.Config{
	Attempts: casRetries,
	Retryable: func(err error) bool {
		return errors.Is(err, ErrStale)
	},
}

// Backend 工作区需要的驻留执行面（`containerbackend.SessionBackend` 自动满足）。
//
// 后端必须兑现会话契约：Create 对同一 ExecutionID 对账命中即复用；
// Exec 的两层失败判据与预算词表；Destroy 幂等。隔离/出站/预算的自报面
// （kernel `backend.EgressEnforcer` / `backend.Capable`）由本包问询，不替
// 后端补声明。
type Backend interface {
	Create(ctx context.Context, spec containerbackend.SessionSpec) (containerbackend.Session, error)
}

// 编译期锚点：containerbackend 的驻留面就是本包的后端面（不另造适配层）。
var _ Backend = containerbackend.SessionBackend(nil)

// Snapshotter 工作区快照面：把工作区当前内容整理成 kernel 产物清单。
//
// 实现方负责遍历/校验内容（清单条目是工作区内部相对路径）；本包负责校验
// 清单自洽、冻结成递增修订，并保存到记录里。快照与登记内容到 Artifact Store
// 是宿主动作：清单条目可逐条交给 R-04 的 `artifactstore.Store.Put`。
type Snapshotter interface {
	Snapshot(ctx context.Context, ref artifact.WorkspaceRef) (artifact.Manifest, error)
}

// CredentialResolver 凭证引用解析面。
//
// 返回值是**环境变量项**（K=V），由本包注入驻留环境；解析值不写入记录、
// 不进错误文案。宿主应保证解析错误不携带凭证明文。
type CredentialResolver interface {
	Resolve(ctx context.Context, ref CredentialRef) ([]string, error)
}

// Option 管理器装配项。
type Option func(*Manager) error

// WithClock 注入时钟（测试与确定性调度用）。
func WithClock(now func() time.Time) Option {
	return func(m *Manager) error {
		if now == nil {
			return errors.Wrap(ErrInvalidSpec, "workspace: 时钟不能为 nil")
		}
		m.now = now
		return nil
	}
}

// WithLeaseTTL 设置可写作用域租约宽度（缺省 DefaultLeaseTTL）。
func WithLeaseTTL(d time.Duration) Option {
	return func(m *Manager) error {
		if d <= 0 {
			return errors.Wrap(ErrInvalidSpec, "workspace: 租约宽度必须为正")
		}
		m.leaseTTL = d
		return nil
	}
}

// WithSnapshotter 注入快照器（声明 SnapshotOnDestroy 时必需）。
func WithSnapshotter(s Snapshotter) Option {
	return func(m *Manager) error {
		if s == nil {
			return errors.Wrap(ErrInvalidSpec, "workspace: 快照器不能为 nil")
		}
		m.snapshotter = s
		return nil
	}
}

// WithCredentialResolver 注入凭证解析器（声明凭证引用时必需）。
func WithCredentialResolver(r CredentialResolver) Option {
	return func(m *Manager) error {
		if r == nil {
			return errors.Wrap(ErrInvalidSpec, "workspace: 凭证解析器不能为 nil")
		}
		m.credentials = r
		return nil
	}
}

// Manager 工作区生命周期管理器。
//
// 并发约定：Prepare/Attach/Snapshot/Destroy/GC 在进程内串行（同一 Manager
// 一把锁）；跨副本由 Store 的版本 + 代次 CAS 线性化。Handle.Exec 不经过这把
// 锁——同一会话上的调用可并发，语义由被调用方决定。
type Manager struct {
	backend     Backend
	store       Store
	snapshotter Snapshotter
	credentials CredentialResolver
	now         func() time.Time
	leaseTTL    time.Duration

	mu sync.Mutex
}

// New 装配一个工作区管理器。
func New(backend Backend, store Store, opts ...Option) (*Manager, error) {
	if backend == nil {
		return nil, ErrNilBackend
	}
	if store == nil {
		return nil, ErrNilStore
	}
	m := &Manager{
		backend:  backend,
		store:    store,
		now:      time.Now,
		leaseTTL: DefaultLeaseTTL,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(m); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// SnapshotResult 一次快照的结果（清单 + 冻结修订 + 更新后的记录）。
type SnapshotResult struct {
	// Manifest 快照清单（kernel artifact.Manifest）。
	Manifest artifact.Manifest
	// Revision 冻结后的工作区修订（代次严格递增）。
	Revision artifact.WorkspaceRevision
	// Generation 记录写入后的代次（Handle 用它更新本地视图）。
	Generation uint64
	// Record 更新后的完整记录（深拷贝）。
	Record Record
}

// GCFailure 一次回收失败。
type GCFailure struct {
	// ID 工作区标识。
	ID string
	// Err 失败原因。
	Err error
}

// GCReport 一次回收的结果。
type GCReport struct {
	// Reclaimed 实际回收（标记销毁）的工作区 ID（按记录视图顺序）。
	Reclaimed []string
	// Failed 回收失败的工作区（失败不静默：记录保持活动，下次 GC 重试）。
	Failed []GCFailure
}

// Prepare 准备一个工作区：命中复用则返回既有驻留环境，否则创建。
//
// 幂等：同一归属、同一执行体、同一环境指纹重复调用不会重建环境；TTL 与
// 租约会续期。环境指纹变化 ⇒ ErrSpecConflict（绝不静默换环境）。同名工作区
// 已被另一个执行体持有且租约未过期 ⇒ ErrInUse。
func (m *Manager) Prepare(ctx context.Context, spec Spec) (*Handle, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	spec = spec.normalize()
	if spec.Lifecycle.SnapshotOnDestroy && m.snapshotter == nil {
		return nil, ErrNoSnapshotter
	}
	if err := m.checkCapabilities(spec); err != nil {
		return nil, err
	}
	fingerprint, err := spec.Fingerprint()
	if err != nil {
		return nil, err
	}
	resolved, err := m.resolveCredentials(ctx, spec)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	handle, err := retry.DoValue(ctx, casRetryCfg, func(_ int) (*Handle, error) {
		view, err := m.store.View(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "workspace: 读取工作区视图失败")
		}
		rec, found := findRecord(view.Records, spec.ID)
		now := m.now()

		if found {
			if err := rec.Validate(); err != nil {
				return nil, err
			}
			if rec.Spec.Owner != spec.Owner {
				return nil, errors.Wrap(ErrOwnerMismatch, fmt.Sprintf(
					"workspace: %q 的归属是 %q（收到 %q）", spec.ID, rec.Spec.Owner, spec.Owner))
			}
			if rec.Spec.Scope != spec.Scope {
				return nil, errors.Wrap(ErrSpecConflict, fmt.Sprintf(
					"workspace: %q 的作用域是 %q（收到 %q）", spec.ID, rec.Spec.Scope, spec.Scope))
			}
		}

		if !found || rec.Destroyed {
			if err := m.checkWriteConflicts(view.Records, spec); err != nil {
				return nil, err
			}
			sess, err := m.createSession(ctx, spec, resolved)
			if err != nil {
				return nil, err
			}
			expected := uint64(0)
			seq := uint64(1)
			if found {
				expected = rec.Generation
				seq = rec.Revision.Seq + 1
			}
			next := newRecord(spec, fingerprint, seq, expected+1, sess.ID(), now, m.leaseWindow(spec.Lifecycle.effectiveTTL()))
			if _, err := m.store.CAS(ctx, view.Version, expected, next); err != nil {
				return nil, err
			}
			return newHandle(m, next, sess), nil
		}

		if !fingerprint.Equal(rec.Fingerprint) {
			return nil, errors.Wrap(ErrSpecConflict, fmt.Sprintf(
				"workspace: %q 的环境指纹已变化（记录 %s，声明 %s）；换环境请先 Destroy 或换 ID",
				spec.ID, rec.Fingerprint, fingerprint))
		}
		policy := spec.Lifecycle.Reuse.resolve(spec.Scope)
		if err := checkLease(rec, spec.Executor, now, policy); err != nil {
			return nil, err
		}
		sess, err := m.createSession(ctx, spec, resolved)
		if err != nil {
			return nil, err
		}
		next := rec
		next.Generation = rec.Generation + 1
		next.Spec = spec
		next.SessionID = sess.ID()
		next.LeaseExecutor = spec.Executor
		next.LeaseUntil = now.Add(m.leaseWindow(spec.Lifecycle.effectiveTTL()))
		next.UpdatedAt = now
		next.ExpiresAt = now.Add(spec.Lifecycle.effectiveTTL())
		if _, err := m.store.CAS(ctx, view.Version, rec.Generation, next); err != nil {
			return nil, err
		}
		return newHandle(m, next, sess), nil
	})
	if errors.Is(err, ErrStale) {
		return nil, errors.Wrap(ErrStale, "workspace: 工作区准备竞争重试耗尽")
	}
	return handle, err
}

// Attach 把既有工作区接给执行体：必须给出归属与代次，代次 0 一律拒绝。
//
// 负向判据：归属不符 ⇒ ErrOwnerMismatch；代次不符 ⇒ ErrStaleGeneration；
// 已销毁 ⇒ ErrDestroyed；可写作用域正被另一个执行体持有 ⇒ ErrInUse。
// Attach 会续租并把记录代次 +1，返回的 Handle 绑定到新代次。
func (m *Manager) Attach(ctx context.Context, id, owner, executor string, generation uint64) (*Handle, error) {
	if err := checkName("工作区 ID", id); err != nil {
		return nil, err
	}
	if err := checkName("工作区归属 Owner", owner); err != nil {
		return nil, err
	}
	if err := checkName("执行体 Executor", executor); err != nil {
		return nil, err
	}
	if generation == 0 {
		return nil, errors.Wrap(ErrStaleGeneration,
			"workspace: Attach 必须给出记录代次（0 不是一次真实写入）")
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	rec, version, err := m.store.Load(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := rec.Validate(); err != nil {
		return nil, err
	}
	if rec.Destroyed {
		return nil, errors.Wrap(ErrDestroyed, fmt.Sprintf("workspace: %q 已销毁", id))
	}
	if rec.Spec.Owner != owner {
		return nil, errors.Wrap(ErrOwnerMismatch, fmt.Sprintf(
			"workspace: %q 的归属是 %q（收到 %q）", id, rec.Spec.Owner, owner))
	}
	if rec.Generation != generation {
		return nil, errors.Wrap(ErrStaleGeneration, fmt.Sprintf(
			"workspace: %q 的记录代次是 %d（收到 %d）", id, rec.Generation, generation))
	}
	if rec.Spec.Lifecycle.SnapshotOnDestroy && m.snapshotter == nil {
		return nil, ErrNoSnapshotter
	}
	if err := m.checkCapabilities(rec.Spec); err != nil {
		return nil, err
	}
	now := m.now()
	policy := rec.Spec.Lifecycle.Reuse.resolve(rec.Spec.Scope)
	if err := checkLease(rec, executor, now, policy); err != nil {
		return nil, err
	}
	resolved, err := m.resolveCredentials(ctx, rec.Spec)
	if err != nil {
		return nil, err
	}
	sess, err := m.createSession(ctx, rec.Spec, resolved)
	if err != nil {
		return nil, err
	}
	next := rec
	next.Generation = rec.Generation + 1
	next.SessionID = sess.ID()
	next.LeaseExecutor = executor
	next.LeaseUntil = now.Add(m.leaseWindow(rec.Spec.Lifecycle.effectiveTTL()))
	next.UpdatedAt = now
	next.ExpiresAt = now.Add(rec.Spec.Lifecycle.effectiveTTL())
	if _, err := m.store.CAS(ctx, version, rec.Generation, next); err != nil {
		if errors.Is(err, ErrStale) {
			return nil, errors.Wrap(ErrStaleGeneration, fmt.Sprintf(
				"workspace: %q 的记录代次在校验后变化（请重新读取后 Attach）", id))
		}
		return nil, err
	}
	return newHandle(m, next, sess), nil
}

// Destroy 销毁工作区（幂等：已销毁返回 nil）。
//
// generation 非 0 时校验记录代次；0 表示「按当前代次」（仍校验归属、执行体
// 与租约）。销毁失败不静默：驻留对象可能仍然活着，记录保持活动，GC 可重试。
// 声明 SnapshotOnDestroy 时先快照；快照失败则不销毁。
func (m *Manager) Destroy(ctx context.Context, id, owner, executor string, generation uint64) error {
	if err := checkName("工作区 ID", id); err != nil {
		return err
	}
	if err := checkName("工作区归属 Owner", owner); err != nil {
		return err
	}
	if err := checkName("执行体 Executor", executor); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	pin := generation
	err := retry.Do(ctx, casRetryCfg, func(_ int) error {
		done, needRetry, err := m.destroyAttempt(ctx, id, owner, executor, pin, true, m.now())
		if err != nil {
			return err
		}
		if done || !needRetry {
			return nil
		}
		// 本次尝试已经销毁了后端会话（或拍过快照），代次钉住已完成使命；
		// 后续重试只补齐墓碑，不再用旧代次拒绝自己。
		pin = 0
		return ErrStale
	})
	if errors.Is(err, ErrStale) {
		return errors.Wrap(ErrStale, fmt.Sprintf("workspace: %q 的销毁竞争重试耗尽", id))
	}
	return err
}

// Snapshot 对工作区拍快照并冻结成递增修订。
//
// 可写作用域要求调用方是当前租约持有者（或租约已过期）；共享只读允许多个
// 读执行体拍快照。清单不合法、没有快照器都明确失败，不落半份修订。
func (m *Manager) Snapshot(ctx context.Context, id, owner, executor string) (SnapshotResult, error) {
	if err := checkName("工作区 ID", id); err != nil {
		return SnapshotResult{}, err
	}
	if err := checkName("工作区归属 Owner", owner); err != nil {
		return SnapshotResult{}, err
	}
	if err := checkName("执行体 Executor", executor); err != nil {
		return SnapshotResult{}, err
	}
	if m.snapshotter == nil {
		return SnapshotResult{}, ErrNoSnapshotter
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	res, err := retry.DoValue(ctx, casRetryCfg, func(_ int) (SnapshotResult, error) {
		rec, version, err := m.store.Load(ctx, id)
		if err != nil {
			return SnapshotResult{}, err
		}
		if err := rec.Validate(); err != nil {
			return SnapshotResult{}, err
		}
		if rec.Destroyed {
			return SnapshotResult{}, errors.Wrap(ErrDestroyed, fmt.Sprintf("workspace: %q 已销毁", id))
		}
		if rec.Spec.Owner != owner {
			return SnapshotResult{}, errors.Wrap(ErrOwnerMismatch, fmt.Sprintf(
				"workspace: %q 的归属是 %q（收到 %q）", id, rec.Spec.Owner, owner))
		}
		now := m.now()
		if rec.Spec.Scope.writable() && rec.LeaseExecutor != executor &&
			rec.LeaseExecutor != "" && now.Before(rec.LeaseUntil) {
			return SnapshotResult{}, errors.Wrap(ErrInUse, fmt.Sprintf(
				"workspace: %q 的租约在 %q 手里（收到 %q）", id, rec.LeaseExecutor, executor))
		}
		next, _, err := m.snapshotRecord(ctx, rec, version, now)
		if err != nil {
			return SnapshotResult{}, err
		}
		return SnapshotResult{
			Manifest:   *next.Manifest,
			Revision:   next.Revision,
			Generation: next.Generation,
			Record:     cloneRecord(next),
		}, nil
	})
	if errors.Is(err, ErrStale) {
		return SnapshotResult{}, errors.Wrap(ErrStale, fmt.Sprintf("workspace: %q 的快照竞争重试耗尽", id))
	}
	return res, err
}

// GC 回收记录侧到期的工作区：TTL 到点的工作区先按声明快照（如需），再销毁
// 驻留环境并落墓碑。单个失败不影响其它回收，失败明细在 GCReport 里可见。
//
// 边界：没有记录驱动的后端孤儿对象由 containerbackend 的 TTL 兜底；本包
// 不列后端资源（SessionBackend 没有 List 面）。
func (m *Manager) GC(ctx context.Context) (GCReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var report GCReport
	view, err := m.store.View(ctx)
	if err != nil {
		return report, errors.Wrap(err, "workspace: 读取工作区视图失败")
	}
	now := m.now()
	for _, rec := range view.Records {
		if rec.Destroyed || now.Before(rec.ExpiresAt) {
			continue
		}
		done := false
		err := retry.Do(ctx, casRetryCfg, func(_ int) error {
			ok, needRetry, err := m.destroyAttempt(ctx, rec.Spec.ID, "", "", 0, false, now)
			if err != nil {
				return err
			}
			if ok {
				done = true
				return nil
			}
			if needRetry {
				return ErrStale
			}
			return nil
		})
		var failure error
		if err != nil && !errors.Is(err, ErrStale) {
			failure = err
		}
		switch {
		case failure != nil:
			report.Failed = append(report.Failed, GCFailure{ID: rec.Spec.ID, Err: failure})
		case done:
			report.Reclaimed = append(report.Reclaimed, rec.Spec.ID)
		}
	}
	if len(report.Failed) > 0 {
		first := report.Failed[0]
		return report, errors.Wrap(ErrGC, fmt.Sprintf(
			"workspace: %d 个工作区回收失败（首个 %s: %v）",
			len(report.Failed), first.ID, first.Err))
	}
	return report, nil
}

// destroyAttempt 一次销毁尝试。
//
// 返回 done=true 表示记录已销毁（本次或此前）；retry=true 表示 CAS 竞争，
// 调用方应重新读记录再试；两者都为 false 表示记录仍活动（例如 GC 期间被
// 续期）。
func (m *Manager) destroyAttempt(ctx context.Context, id, owner, executor string, pin uint64, enforceActor bool, now time.Time) (done, retry bool, err error) {
	rec, version, lerr := m.store.Load(ctx, id)
	if lerr != nil {
		if errors.Is(lerr, ErrNotFound) {
			return true, false, nil
		}
		return false, false, errors.Wrap(lerr, "workspace: 读取工作区记录失败")
	}
	if err := rec.Validate(); err != nil {
		return false, false, err
	}
	if rec.Destroyed {
		return true, false, nil
	}
	if !enforceActor && now.Before(rec.ExpiresAt) {
		return false, false, nil // GC 期间被续期
	}
	if enforceActor {
		if rec.Spec.Owner != owner {
			return false, false, errors.Wrap(ErrOwnerMismatch, fmt.Sprintf(
				"workspace: %q 的归属是 %q（收到 %q）", id, rec.Spec.Owner, owner))
		}
		if pin != 0 && rec.Generation != pin {
			return false, false, errors.Wrap(ErrStaleGeneration, fmt.Sprintf(
				"workspace: %q 的记录代次是 %d（收到 %d）", id, rec.Generation, pin))
		}
		if rec.Spec.Scope.writable() && rec.LeaseExecutor != "" && rec.LeaseExecutor != executor &&
			now.Before(rec.LeaseUntil) {
			return false, false, errors.Wrap(ErrInUse, fmt.Sprintf(
				"workspace: %q 的租约在 %q 手里（收到 %q）", id, rec.LeaseExecutor, executor))
		}
	}

	if rec.Spec.Lifecycle.SnapshotOnDestroy {
		if m.snapshotter == nil {
			return false, false, ErrNoSnapshotter
		}
		next, nextVersion, serr := m.snapshotRecord(ctx, rec, version, now)
		if serr != nil {
			if errors.Is(serr, ErrStale) {
				return false, true, nil
			}
			return false, false, serr
		}
		rec, version = next, nextVersion
	}

	// 销毁前对账：会话不存在时 Create 会建一个空的再销毁（幂等收场），
	// 因此这一步不重新解析凭证——销毁不应依赖凭证系统可用。
	sess, cerr := m.createSession(ctx, rec.Spec, nil)
	if cerr != nil {
		return false, false, errors.Wrap(cerr, "workspace: 销毁前对账失败")
	}
	if derr := sess.Destroy(ctx); derr != nil {
		return false, false, errors.Wrap(derr, fmt.Sprintf(
			"workspace: 销毁驻留环境失败（记录保持活动，等待重试）: %q", id))
	}

	next := rec
	next.Generation = rec.Generation + 1
	next.Destroyed = true
	next.SessionID = ""
	next.LeaseExecutor = ""
	next.LeaseUntil = time.Time{}
	next.UpdatedAt = now
	next.ExpiresAt = now
	if _, err := m.store.CAS(ctx, version, rec.Generation, next); err != nil {
		if errors.Is(err, ErrStale) {
			return false, true, nil
		}
		return false, false, err
	}
	return true, false, nil
}

// snapshotRecord 拍快照并 CAS 冻结修订（调用方已持有 Manager 锁）。
func (m *Manager) snapshotRecord(ctx context.Context, rec Record, version uint64, now time.Time) (Record, uint64, error) {
	if m.snapshotter == nil {
		return rec, version, ErrNoSnapshotter
	}
	manifest, err := m.snapshotter.Snapshot(ctx, rec.Ref)
	if err != nil {
		return rec, version, errors.Wrap(err, fmt.Sprintf(
			"workspace: 快照失败: %q", rec.Spec.ID))
	}
	if err := manifest.Validate(); err != nil {
		return rec, version, errors.Wrap(err, fmt.Sprintf(
			"workspace: 快照清单不合法: %q", rec.Spec.ID))
	}
	revision := artifact.WorkspaceRevision{
		Workspace: rec.Ref,
		Seq:       rec.Revision.Seq + 1,
		Digest:    manifest.Digest,
	}
	if err := artifact.CheckRevision(rec.Revision, revision); err != nil {
		return rec, version, errors.Wrap(err, fmt.Sprintf(
			"workspace: 快照修订不合法: %q", rec.Spec.ID))
	}
	next := rec
	next.Generation = rec.Generation + 1
	next.Revision = revision
	next.Manifest = &manifest
	next.UpdatedAt = now
	newVersion, err := m.store.CAS(ctx, version, rec.Generation, next)
	if err != nil {
		return rec, version, err
	}
	return next, newVersion, nil
}

// createSession 构造驻留声明并创建/对账会话。
func (m *Manager) createSession(ctx context.Context, spec Spec, resolved []string) (containerbackend.Session, error) {
	sessionSpec, err := spec.sessionSpec(resolved)
	if err != nil {
		return nil, err
	}
	sess, err := m.backend.Create(ctx, sessionSpec)
	if err != nil {
		return nil, errors.Wrap(err, fmt.Sprintf("workspace: 创建驻留环境失败: %q", spec.ID))
	}
	if sess == nil || strings.TrimSpace(sess.ID()) == "" {
		return nil, errors.Wrap(ErrInvalidSession, fmt.Sprintf(
			"workspace: 执行后端返回了没有标识的会话: %q", spec.ID))
	}
	return sess, nil
}

// resolveCredentials 解析全部凭证引用。
func (m *Manager) resolveCredentials(ctx context.Context, spec Spec) ([]string, error) {
	if len(spec.Credentials) == 0 {
		return nil, nil
	}
	if m.credentials == nil {
		return nil, ErrCredentialResolverMissing
	}
	out := make([]string, 0, len(spec.Credentials))
	for _, ref := range spec.Credentials {
		env, err := m.credentials.Resolve(ctx, ref)
		if err != nil {
			return nil, errors.Wrap(err, fmt.Sprintf(
				"workspace: 凭证 %q 解析失败", ref.Ref))
		}
		out = append(out, env...)
	}
	return out, nil
}

// checkCapabilities 问询后端能否兑取出站与内存要求（复用 kernel 判据）。
func (m *Manager) checkCapabilities(spec Spec) error {
	if spec.Network.Mode.Satisfies(sandbox.EgressProxy) {
		ee, ok := m.backend.(kernelbackend.EgressEnforcer)
		if !ok {
			return errors.Wrap(kernelbackend.ErrSilent, fmt.Sprintf(
				"workspace: 要求出站 %s，后端未声明出站能力面", spec.Network.Mode))
		}
		got := ee.Egress()
		if !got.Valid() {
			return errors.Wrap(kernelbackend.ErrNotSatisfied, fmt.Sprintf(
				"workspace: 后端声明的出站档位越界（%d）", int(got)))
		}
		if !got.Satisfies(spec.Network.Mode) {
			return errors.Wrap(kernelbackend.ErrNotSatisfied, fmt.Sprintf(
				"workspace: 要求出站 %s，后端只能强制 %s", spec.Network.Mode, got))
		}
	}
	if spec.Resources.Memory > 0 {
		c, ok := m.backend.(kernelbackend.Capable)
		if !ok {
			return errors.Wrap(kernelbackend.ErrSilent, fmt.Sprintf(
				"workspace: 要求内存上限 %d，后端未声明预算能力面", spec.Resources.Memory))
		}
		budget := sandbox.Budget{MaxMemory: spec.Resources.Memory}
		if !c.Capable(budget) {
			return errors.Wrap(kernelbackend.ErrNotSatisfied, fmt.Sprintf(
				"workspace: 要求内存上限 %d，后端自报兜不住", spec.Resources.Memory))
		}
	}
	return nil
}

// checkWriteConflicts 判新工作区的可写区是否与其它活动工作区重叠。
//
// 判据直接复用 kernel worktree（含声明自检）；检查基于同一份存储视图，
// 配合 Store 的版本 CAS 让并发创建不会双赢。
func (m *Manager) checkWriteConflicts(records []Record, spec Spec) error {
	if len(spec.Writable) == 0 {
		return nil
	}
	spaces := []worktree.Workspace{spec.worktree()}
	for _, rec := range records {
		if rec.Destroyed || rec.Spec.ID == spec.ID || len(rec.Spec.Writable) == 0 {
			continue
		}
		spaces = append(spaces, rec.Spec.worktree())
	}
	plan, err := worktree.New(spaces)
	if err != nil {
		return errors.Wrap(ErrCorruptRecord,
			"workspace: 活动工作区声明自检失败: "+err.Error())
	}
	for _, conflict := range plan.Conflicts() {
		var otherID, ourPattern, theirPattern string
		switch {
		case conflict.A == spec.ID:
			otherID, ourPattern, theirPattern = conflict.B, conflict.PatternA, conflict.PatternB
		case conflict.B == spec.ID:
			otherID, ourPattern, theirPattern = conflict.A, conflict.PatternB, conflict.PatternA
		default:
			continue
		}
		return errors.Wrap(ErrWriteConflict, fmt.Sprintf(
			"workspace: %q 的可写区 %q 与 %q 的可写区 %q 重叠",
			spec.ID, ourPattern, otherID, theirPattern))
	}
	return nil
}

// findRecord 在记录视图里按 ID 查找。
func findRecord(records []Record, id string) (Record, bool) {
	for _, rec := range records {
		if rec.Spec.ID == id {
			return rec, true
		}
	}
	return Record{}, false
}

// newRecord 构造一条新记录（创建或销毁后重建）。
func newRecord(spec Spec, fingerprint artifact.Digest, seq, generation uint64, sessionID string, now time.Time, leaseWindow time.Duration) Record {
	ttl := spec.Lifecycle.effectiveTTL()
	return Record{
		Spec:        spec,
		Ref:         spec.ref(),
		Fingerprint: fingerprint,
		Revision: artifact.WorkspaceRevision{
			Workspace: spec.ref(),
			Seq:       seq,
			Digest:    fingerprint,
		},
		Generation:    generation,
		SessionID:     sessionID,
		LeaseExecutor: spec.Executor,
		LeaseUntil:    now.Add(leaseWindow),
		CreatedAt:     now,
		UpdatedAt:     now,
		ExpiresAt:     now.Add(ttl),
	}
}

// leaseWindow 租约不得长于 TTL（否则记录已到点，租约还宣称「有人在用」）。
func (m *Manager) leaseWindow(ttl time.Duration) time.Duration {
	if ttl <= 0 || m.leaseTTL <= 0 {
		return DefaultLeaseTTL
	}
	if m.leaseTTL < ttl {
		return m.leaseTTL
	}
	return ttl
}

// checkLease 判可写作用域的租约能否被 requester 接管。
func checkLease(rec Record, requester string, now time.Time, policy ReusePolicy) error {
	if !rec.Spec.Scope.writable() {
		return nil
	}
	if rec.LeaseExecutor == "" || rec.LeaseExecutor == requester {
		return nil
	}
	if now.Before(rec.LeaseUntil) {
		return errors.Wrap(ErrInUse, fmt.Sprintf(
			"workspace: %q 的租约在 %q 手里（到 %s）",
			rec.Spec.ID, rec.LeaseExecutor, rec.LeaseUntil.UTC().Format(time.RFC3339)))
	}
	if policy == ReuseNever {
		return errors.Wrap(ErrInUse, fmt.Sprintf(
			"workspace: %q 的租约已过期，但复用策略是 never（先 Destroy 再重建）", rec.Spec.ID))
	}
	return nil
}
