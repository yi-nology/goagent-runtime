package workspace

import (
	"context"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"
	kernelbackend "github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/worktree"

	"github.com/yi-nology/goagent-runtime/containerbackend"
)

// Handle 一个活动工作区的句柄：驻留会话 + 记录快照。
//
// Handle 绑定创建/接管时的记录代次；外部 Attach/续租会让代次前进，此时
// 旧 Handle 的 Destroy 会得到 ErrStaleGeneration（重新 Attach 即可）。Exec
// 不校验代次——它是环境使用面，不是记录写面。
type Handle struct {
	mgr     *Manager
	session containerbackend.Session

	mu     sync.RWMutex
	rec    Record
	closed bool
}

// newHandle 构造句柄（调用方已持有 Manager 锁）。
func newHandle(mgr *Manager, rec Record, session containerbackend.Session) *Handle {
	return &Handle{mgr: mgr, session: session, rec: cloneRecord(rec)}
}

// ID 工作区标识。
func (h *Handle) ID() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Spec.ID
}

// Scope 工作区作用域。
func (h *Handle) Scope() Scope {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Spec.Scope
}

// Owner 工作区归属。
func (h *Handle) Owner() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Spec.Owner
}

// Executor 当前执行体身份。
//
// 创建后发生接管时，这里是当前租约持有者（Attach 的执行体）；Spec.Executor
// 只记录创建者，不再是「谁在用这个环境」。
func (h *Handle) Executor() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.actor()
}

// actor 当前句柄的执行体身份（租约持有者优先）。
func (h *Handle) actor() string {
	if h.rec.LeaseExecutor != "" {
		return h.rec.LeaseExecutor
	}
	return h.rec.Spec.Executor
}

// SessionID 后端侧驻留对象标识。
func (h *Handle) SessionID() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.SessionID
}

// Generation 句柄绑定的记录代次。
func (h *Handle) Generation() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Generation
}

// Revision 当前工作区修订（初始为环境指纹；快照后代次递增、摘要为清单总摘要）。
func (h *Handle) Revision() artifact.WorkspaceRevision {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Revision
}

// Fingerprint 环境指纹（复用命中判据）。
func (h *Handle) Fingerprint() artifact.Digest {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Fingerprint
}

// Record 返回记录的深拷贝（宿主审计/持久化用，改不动句柄内部状态）。
func (h *Handle) Record() Record {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return cloneRecord(h.rec)
}

// Session 返回底层驻留会话（需要直接 Exec 的宿主用；生命周期仍归 Handle）。
func (h *Handle) Session() containerbackend.Session {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil
	}
	return h.session
}

// Exec 在驻留环境里执行一次调用。
//
// 判据与 containerbackend 会话面逐字同源：error = 基础设施故障；
// Result{OK=false} = 调用自己失败。声明面写拒绝见 CheckWrite——Exec 不解析
// argv，真正的强制归挂载只读与后端隔离。
func (h *Handle) Exec(ctx context.Context, call containerbackend.SessionCall) (kernelbackend.Result, error) {
	h.mu.RLock()
	closed := h.closed
	sess := h.session
	h.mu.RUnlock()
	if closed || sess == nil {
		return kernelbackend.Result{}, errors.Wrap(ErrDestroyed, "workspace: 句柄已销毁")
	}
	if err := call.Validate(); err != nil {
		return kernelbackend.Result{}, err
	}
	return sess.Exec(ctx, call)
}

// CheckWrite 判声明面是否允许写这个路径（worktree 相对路径词表）。
//
// 共享只读与没有可写区的工作区一律拒绝——fail-closed：漏写的声明不能让
// 工作区变成全域可写。
func (h *Handle) CheckWrite(path string) error {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return errors.Wrap(ErrDestroyed, "workspace: 句柄已销毁")
	}
	if !h.rec.Spec.Scope.writable() || len(h.rec.Spec.Writable) == 0 {
		return ErrReadOnly
	}
	if !h.rec.Spec.worktree().CanWrite(path) {
		return ErrReadOnly
	}
	return nil
}

// CanRead 判声明面是否允许读这个路径（可写区天然可读）。
func (h *Handle) CanRead(path string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return false
	}
	return h.rec.Spec.worktree().CanRead(path)
}

// Workspace 返回声明面的工作区（只读快照）。
func (h *Handle) Workspace() worktree.Workspace {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rec.Spec.worktree()
}

// Snapshot 拍快照并冻结递增修订；句柄代次随记录写入前进。
func (h *Handle) Snapshot(ctx context.Context) (artifact.Manifest, artifact.WorkspaceRevision, error) {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return artifact.Manifest{}, artifact.WorkspaceRevision{}, errors.Wrap(ErrDestroyed, "workspace: 句柄已销毁")
	}
	id, owner, executor := h.rec.Spec.ID, h.rec.Spec.Owner, h.actor()
	h.mu.RUnlock()
	res, err := h.mgr.Snapshot(ctx, id, owner, executor)
	if err != nil {
		return artifact.Manifest{}, artifact.WorkspaceRevision{}, err
	}
	h.mu.Lock()
	h.rec = cloneRecord(res.Record)
	h.mu.Unlock()
	return res.Manifest, res.Revision, nil
}

// Destroy 销毁工作区并关闭句柄（幂等：已销毁返回 nil）。
//
// 销毁失败不关闭句柄：驻留环境可能还活着，调用方可以重试或交给 GC。
func (h *Handle) Destroy(ctx context.Context) error {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return nil
	}
	id, owner, executor, generation := h.rec.Spec.ID, h.rec.Spec.Owner, h.actor(), h.rec.Generation
	h.mu.RUnlock()

	if err := h.mgr.Destroy(ctx, id, owner, executor, generation); err != nil {
		return err
	}
	h.mu.Lock()
	h.closed = true
	h.session = nil
	h.rec.Destroyed = true
	h.rec.SessionID = ""
	h.rec.LeaseExecutor = ""
	h.rec.LeaseUntil = time.Time{}
	h.mu.Unlock()
	return nil
}
