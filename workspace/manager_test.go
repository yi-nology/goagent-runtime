package workspace_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/artifact"
	kernelbackend "github.com/yi-nology/goagent-kernel/backend"

	"github.com/yi-nology/goagent-runtime/artifactstore"
	"github.com/yi-nology/goagent-runtime/artifactstore/localfs"
	"github.com/yi-nology/goagent-runtime/containerbackend"
	"github.com/yi-nology/goagent-runtime/workspace"
)

// ---------- 替身 ----------

type fakeSession struct {
	id string

	mu         sync.Mutex
	destroyed  bool
	destroyErr error
	calls      []containerbackend.SessionCall
}

func (s *fakeSession) ID() string { return s.id }

func (s *fakeSession) Exec(_ context.Context, call containerbackend.SessionCall) (kernelbackend.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.destroyed {
		return kernelbackend.Result{}, errors.New("fake: 会话已销毁")
	}
	s.calls = append(s.calls, call)
	if len(call.Args) > 0 && call.Args[0] == "fail" {
		return kernelbackend.Result{OK: false, ExitCode: 1, Stderr: "failed"}, nil
	}
	return kernelbackend.Result{OK: true, Stdout: "ok"}, nil
}

func (s *fakeSession) Destroy(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.destroyErr != nil {
		return s.destroyErr
	}
	s.destroyed = true
	return nil
}

func (s *fakeSession) isDestroyed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.destroyed
}

type fakeBackend struct {
	mu       sync.Mutex
	sessions map[string]*fakeSession
	seq      int
	creates  int // 实际新建会话数（幂等对账命中不增）
	requests []containerbackend.SessionSpec
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{sessions: make(map[string]*fakeSession)}
}

func (b *fakeBackend) Create(_ context.Context, spec containerbackend.SessionSpec) (containerbackend.Session, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests = append(b.requests, spec)
	if s, ok := b.sessions[spec.ExecutionID]; ok && !s.isDestroyed() {
		return s, nil
	}
	b.seq++
	s := &fakeSession{id: fmt.Sprintf("sess-%d", b.seq)}
	b.sessions[spec.ExecutionID] = s
	b.creates++
	return s, nil
}

func (b *fakeBackend) lastRequest() containerbackend.SessionSpec {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.requests) == 0 {
		return containerbackend.SessionSpec{}
	}
	return b.requests[len(b.requests)-1]
}

func (b *fakeBackend) createCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.creates
}

func (b *fakeBackend) liveSessionCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, s := range b.sessions {
		if !s.isDestroyed() {
			n++
		}
	}
	return n
}

func (b *fakeBackend) setDestroyErr(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.sessions {
		s.mu.Lock()
		s.destroyErr = err
		s.mu.Unlock()
	}
}

type egressBackend struct {
	*fakeBackend
	mode sandbox.EgressMode
}

func (e *egressBackend) Egress() sandbox.EgressMode { return e.mode }

type capableBackend struct {
	*fakeBackend
	ok bool
}

func (c *capableBackend) Capable(sandbox.Budget) bool { return c.ok }

type fakeSnapshotter struct {
	mu       sync.Mutex
	calls    int
	manifest artifact.Manifest
	err      error
}

func newFakeSnapshotter(t *testing.T) *fakeSnapshotter {
	t.Helper()
	m, err := artifact.NewManifest([]artifact.Entry{
		{Path: "out/report.md", Digest: artifact.NewDigest([]byte("report")), Size: 6},
		{Path: "out/log.txt", Digest: artifact.NewDigest([]byte("log")), Size: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &fakeSnapshotter{manifest: m}
}

func (s *fakeSnapshotter) Snapshot(context.Context, artifact.WorkspaceRef) (artifact.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return artifact.Manifest{}, s.err
	}
	return s.manifest, nil
}

func (s *fakeSnapshotter) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type fakeResolver struct {
	env map[string][]string
	err error
}

func (r *fakeResolver) Resolve(_ context.Context, ref workspace.CredentialRef) ([]string, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.env[ref.Ref], nil
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newManager(t *testing.T, backend workspace.Backend, store workspace.Store, clock *fakeClock, opts ...workspace.Option) *workspace.Manager {
	t.Helper()
	opts = append([]workspace.Option{workspace.WithClock(clock.Now)}, opts...)
	mgr, err := workspace.New(backend, store, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return mgr
}

func mustPrepare(t *testing.T, mgr *workspace.Manager, spec workspace.Spec) *workspace.Handle {
	t.Helper()
	h, err := mgr.Prepare(context.Background(), spec)
	if err != nil {
		t.Fatalf("Prepare(%s/%s): %v", spec.ID, spec.Scope, err)
	}
	return h
}

func mustLoad(t *testing.T, store workspace.Store, id string) workspace.Record {
	t.Helper()
	rec, _, err := store.Load(context.Background(), id)
	if err != nil {
		t.Fatalf("Load(%s): %v", id, err)
	}
	return rec
}

// ---------- 五类作用域 ----------

func TestPrepareAllScopes(t *testing.T) {
	for _, scope := range workspace.AllScopes() {
		t.Run(string(scope), func(t *testing.T) {
			clock := newFakeClock()
			backend := newFakeBackend()
			mgr := newManager(t, backend, workspace.NewMemStore(), clock)
			spec := baseSpec(scope)
			spec.ID = "ws-" + string(scope)
			if scope != workspace.ScopeSharedReadOnly {
				spec.Writable = []string{"out/"}
			}
			h := mustPrepare(t, mgr, spec)
			if h.ID() != spec.ID || h.Scope() != scope || h.Owner() != spec.Owner {
				t.Fatalf("句柄身份不对: id=%s scope=%s owner=%s", h.ID(), h.Scope(), h.Owner())
			}
			if h.SessionID() == "" {
				t.Fatal("句柄缺会话标识")
			}
			res, err := h.Exec(context.Background(), containerbackend.SessionCall{Args: []string{"true"}})
			if err != nil || !res.OK {
				t.Fatalf("Exec = %+v, %v", res, err)
			}
			if scope == workspace.ScopeSharedReadOnly {
				if err := h.CheckWrite("out/report.md"); !errors.Is(err, workspace.ErrReadOnly) {
					t.Fatalf("共享只读写拒绝 = %v，want ErrReadOnly", err)
				}
				if !h.CanRead("input/a.txt") {
					t.Fatal("共享只读应能读声明里的只读区")
				}
			} else {
				if err := h.CheckWrite("out/report.md"); err != nil {
					t.Fatalf("可写作用域拒绝合法写: %v", err)
				}
				if err := h.CheckWrite("other/x"); !errors.Is(err, workspace.ErrReadOnly) {
					t.Fatalf("声明外路径应拒绝: %v", err)
				}
			}
			if err := h.Destroy(context.Background()); err != nil {
				t.Fatalf("Destroy: %v", err)
			}
		})
	}
}

func TestSharedReadOnlySpecRules(t *testing.T) {
	spec := baseSpec(workspace.ScopeSharedReadOnly)
	spec.Writable = []string{"out/"}
	if err := spec.Validate(); !errors.Is(err, workspace.ErrScopeViolation) {
		t.Fatalf("共享只读声明可写区应拒: %v", err)
	}
	spec = baseSpec(workspace.ScopeSharedReadOnly)
	spec.Mounts = []kernelbackend.Mount{{Source: "/e", Target: "/work"}}
	if err := spec.Validate(); !errors.Is(err, workspace.ErrScopeViolation) {
		t.Fatalf("共享只读可写挂载应拒: %v", err)
	}
}

func TestIsolatedWritableConflict(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	mgr := newManager(t, backend, workspace.NewMemStore(), clock)

	a := baseSpec(workspace.ScopeIsolatedWritable)
	a.ID = "ws-a"
	a.Executor = "exec-a"
	a.Writable = []string{"out/"}
	mustPrepare(t, mgr, a)

	b := baseSpec(workspace.ScopeIsolatedWritable)
	b.ID = "ws-b"
	b.Executor = "exec-b"
	b.Writable = []string{"out/report.md"}
	if _, err := mgr.Prepare(context.Background(), b); !errors.Is(err, workspace.ErrWriteConflict) {
		t.Fatalf("重叠可写区应拒: %v", err)
	}

	b.Writable = []string{"other/"}
	mustPrepare(t, mgr, b)

	// 冲突者在被销毁后，重叠声明可以装配。
	h := mustPrepare(t, mgr, a)
	if err := h.Destroy(context.Background()); err != nil {
		t.Fatal(err)
	}
	c := baseSpec(workspace.ScopeIsolatedWritable)
	c.ID = "ws-c"
	c.Executor = "exec-c"
	c.Writable = []string{"out/nested/"}
	mustPrepare(t, mgr, c)
}

// ---------- 幂等 / 复用 ----------

func TestPrepareIdempotentAndSpecConflict(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	resolver := &fakeResolver{env: map[string][]string{
		"cred-a": {"TOKEN=a"},
		"cred-b": {"TOKEN=b"},
	}}
	mgr := newManager(t, backend, store, clock, workspace.WithCredentialResolver(resolver))

	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}
	spec.Credentials = []workspace.CredentialRef{{Ref: "cred-a"}}
	h1 := mustPrepare(t, mgr, spec)
	h2 := mustPrepare(t, mgr, spec)
	if h1.SessionID() != h2.SessionID() {
		t.Fatalf("幂等 Prepare 重建了会话: %s vs %s", h1.SessionID(), h2.SessionID())
	}
	if backend.createCount() != 1 {
		t.Fatalf("实际新建会话 = %d，want 1", backend.createCount())
	}

	// 环境声明变化 ⇒ 拒绝隐式换环境。
	changedImage := spec
	changedImage.Image = "example/img@sha256:def"
	if _, err := mgr.Prepare(context.Background(), changedImage); !errors.Is(err, workspace.ErrSpecConflict) {
		t.Fatalf("换镜像应 ErrSpecConflict: %v", err)
	}
	changedEnv := spec
	changedEnv.Env = []string{"A=1"}
	if _, err := mgr.Prepare(context.Background(), changedEnv); !errors.Is(err, workspace.ErrSpecConflict) {
		t.Fatalf("换环境变量应 ErrSpecConflict: %v", err)
	}
	changedCred := spec
	changedCred.Credentials = []workspace.CredentialRef{{Ref: "cred-b"}}
	if _, err := mgr.Prepare(context.Background(), changedCred); !errors.Is(err, workspace.ErrSpecConflict) {
		t.Fatalf("换凭证引用应 ErrSpecConflict: %v", err)
	}
	changedScope := spec
	changedScope.Scope = workspace.ScopeSession
	if _, err := mgr.Prepare(context.Background(), changedScope); !errors.Is(err, workspace.ErrSpecConflict) {
		t.Fatalf("换作用域应 ErrSpecConflict: %v", err)
	}
	changedOwner := spec
	changedOwner.Owner = "run-2"
	if _, err := mgr.Prepare(context.Background(), changedOwner); !errors.Is(err, workspace.ErrOwnerMismatch) {
		t.Fatalf("换归属应 ErrOwnerMismatch: %v", err)
	}

	// 生命周期不是环境：TTL 变化复用同一会话并续期。
	before := mustLoad(t, store, spec.ID)
	clock.Advance(30 * time.Minute)
	renewed := spec
	renewed.Lifecycle.TTL = 2 * time.Hour
	h3 := mustPrepare(t, mgr, renewed)
	if h3.SessionID() != h1.SessionID() {
		t.Fatalf("TTL 变化不该重建会话: %s vs %s", h3.SessionID(), h1.SessionID())
	}
	after := mustLoad(t, store, spec.ID)
	if !after.ExpiresAt.After(before.ExpiresAt) {
		t.Fatalf("Prepare 未续期: before=%s after=%s", before.ExpiresAt, after.ExpiresAt)
	}

	// 同一归属、不同执行体、租约未过期 ⇒ ErrInUse。
	taken := spec
	taken.Executor = "exec-2"
	if _, err := mgr.Prepare(context.Background(), taken); !errors.Is(err, workspace.ErrInUse) {
		t.Fatalf("租约未过期应 ErrInUse: %v", err)
	}
}

func TestRecreateAfterDestroy(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr := newManager(t, backend, store, clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}

	h := mustPrepare(t, mgr, spec)
	firstSession := h.SessionID()
	firstRev := h.Revision()
	if err := h.Destroy(context.Background()); err != nil {
		t.Fatal(err)
	}
	h2 := mustPrepare(t, mgr, spec)
	if h2.SessionID() == firstSession {
		t.Fatal("销毁后重建沿用了旧会话")
	}
	if backend.createCount() != 2 {
		t.Fatalf("实际新建会话 = %d，want 2", backend.createCount())
	}
	rev := h2.Revision()
	if rev.Seq != firstRev.Seq+1 {
		t.Fatalf("重建修订代次 = %d，want %d", rev.Seq, firstRev.Seq+1)
	}
}

// ---------- Attach 代次 ----------

func TestAttachGenerationAndTakeover(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	mgr := newManager(t, backend, workspace.NewMemStore(), clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}
	h := mustPrepare(t, mgr, spec)
	gen := h.Generation()

	ctx := context.Background()
	if _, err := mgr.Attach(ctx, spec.ID, spec.Owner, spec.Executor, 0); !errors.Is(err, workspace.ErrStaleGeneration) {
		t.Fatalf("代次 0 应拒: %v", err)
	}
	if _, err := mgr.Attach(ctx, spec.ID, "other-owner", spec.Executor, gen); !errors.Is(err, workspace.ErrOwnerMismatch) {
		t.Fatalf("归属不符应拒: %v", err)
	}
	if _, err := mgr.Attach(ctx, spec.ID, spec.Owner, spec.Executor, gen+10); !errors.Is(err, workspace.ErrStaleGeneration) {
		t.Fatalf("代次不符应拒: %v", err)
	}
	if _, err := mgr.Attach(ctx, spec.ID, spec.Owner, "exec-2", gen); !errors.Is(err, workspace.ErrInUse) {
		t.Fatalf("租约未过期时他人 Attach 应拒: %v", err)
	}
	h2, err := mgr.Attach(ctx, spec.ID, spec.Owner, spec.Executor, gen)
	if err != nil {
		t.Fatalf("合法 Attach: %v", err)
	}
	if h2.Generation() != gen+1 {
		t.Fatalf("Attach 后代次 = %d，want %d", h2.Generation(), gen+1)
	}

	// 租约过期后按复用策略接管（run 缺省 always）。
	clock.Advance(workspace.DefaultLeaseTTL + time.Minute)
	h3, err := mgr.Attach(ctx, spec.ID, spec.Owner, "exec-2", h2.Generation())
	if err != nil {
		t.Fatalf("租约过期后接管: %v", err)
	}
	if h3.Executor() != "exec-2" {
		t.Fatalf("接管执行体 = %q", h3.Executor())
	}

	// 隔离可写缺省 never：租约过期也不自动接管。
	iso := baseSpec(workspace.ScopeIsolatedWritable)
	iso.ID = "ws-iso"
	iso.Executor = "exec-a"
	iso.Writable = []string{"iso-out/"}
	h4 := mustPrepare(t, mgr, iso)
	clock.Advance(workspace.DefaultLeaseTTL + time.Minute)
	if _, err := mgr.Attach(ctx, iso.ID, iso.Owner, "exec-b", h4.Generation()); !errors.Is(err, workspace.ErrInUse) {
		t.Fatalf("never 策略不应自动接管: %v", err)
	}

	// 销毁后 Attach ⇒ ErrDestroyed。
	if err := h3.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Attach(ctx, spec.ID, spec.Owner, "exec-2", h3.Generation()); !errors.Is(err, workspace.ErrDestroyed) {
		t.Fatalf("已销毁工作区 Attach 应拒: %v", err)
	}
}

// ---------- Destroy ----------

func TestDestroyOwnershipAndIdempotence(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr := newManager(t, backend, store, clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}
	h := mustPrepare(t, mgr, spec)
	gen := h.Generation()
	ctx := context.Background()

	if err := mgr.Destroy(ctx, spec.ID, "other", spec.Executor, gen); !errors.Is(err, workspace.ErrOwnerMismatch) {
		t.Fatalf("错归属应拒: %v", err)
	}
	if err := mgr.Destroy(ctx, spec.ID, spec.Owner, spec.Executor, gen+1); !errors.Is(err, workspace.ErrStaleGeneration) {
		t.Fatalf("错代次应拒: %v", err)
	}
	if err := mgr.Destroy(ctx, spec.ID, spec.Owner, "exec-2", gen); !errors.Is(err, workspace.ErrInUse) {
		t.Fatalf("他人销毁活动租约应拒: %v", err)
	}
	if err := mgr.Destroy(ctx, spec.ID, spec.Owner, spec.Executor, gen); err != nil {
		t.Fatalf("合法销毁: %v", err)
	}
	if err := mgr.Destroy(ctx, spec.ID, spec.Owner, spec.Executor, gen); err != nil {
		t.Fatalf("重复销毁应幂等: %v", err)
	}
	rec := mustLoad(t, store, spec.ID)
	if !rec.Destroyed || rec.SessionID != "" {
		t.Fatalf("销毁记录不对: %+v", rec)
	}
	if backend.liveSessionCount() != 0 {
		t.Fatalf("销毁后仍有 %d 个活动会话", backend.liveSessionCount())
	}
	// 此处是 Manager.Destroy（不是 Handle.Destroy）：句柄不会自动感知外部
	// 销毁，先让句柄收口，再验证本地拒绝服务。
	if err := h.Destroy(ctx); err != nil {
		t.Fatalf("句柄收口: %v", err)
	}
	if _, err := h.Exec(ctx, containerbackend.SessionCall{Args: []string{"true"}}); !errors.Is(err, workspace.ErrDestroyed) {
		t.Fatalf("销毁后 Exec 应拒: %v", err)
	}
	if _, _, err := h.Snapshot(ctx); !errors.Is(err, workspace.ErrDestroyed) {
		t.Fatalf("销毁后 Snapshot 应拒: %v", err)
	}
	if err := h.Destroy(ctx); err != nil {
		t.Fatalf("句柄重复销毁应幂等: %v", err)
	}
}

// ---------- TTL / GC ----------

func TestTTLGC(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr := newManager(t, backend, store, clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Lifecycle.TTL = 10 * time.Minute

	mustPrepare(t, mgr, spec)
	report, err := mgr.GC(context.Background())
	if err != nil {
		t.Fatalf("未到期 GC: %v", err)
	}
	if len(report.Reclaimed) != 0 {
		t.Fatalf("未到期不应回收: %+v", report)
	}
	clock.Advance(11 * time.Minute)
	report, err = mgr.GC(context.Background())
	if err != nil {
		t.Fatalf("到期 GC: %v", err)
	}
	if len(report.Reclaimed) != 1 || report.Reclaimed[0] != spec.ID {
		t.Fatalf("回收报告不对: %+v", report)
	}
	if !mustLoad(t, store, spec.ID).Destroyed {
		t.Fatal("GC 后记录未标记销毁")
	}
	if backend.liveSessionCount() != 0 {
		t.Fatal("GC 后驻留会话未销毁")
	}
}

func TestGCFailureIsVisibleAndRetriable(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr := newManager(t, backend, store, clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Lifecycle.TTL = time.Minute
	mustPrepare(t, mgr, spec)

	backend.setDestroyErr(errors.New("boom"))
	clock.Advance(2 * time.Minute)
	report, err := mgr.GC(context.Background())
	if !errors.Is(err, workspace.ErrGC) {
		t.Fatalf("销毁失败应返回 ErrGC: %v", err)
	}
	if len(report.Failed) != 1 || report.Failed[0].ID != spec.ID {
		t.Fatalf("失败报告不对: %+v", report)
	}
	if mustLoad(t, store, spec.ID).Destroyed {
		t.Fatal("销毁失败却落了墓碑（泄漏被静默）")
	}

	backend.setDestroyErr(nil)
	report, err = mgr.GC(context.Background())
	if err != nil {
		t.Fatalf("重试 GC: %v", err)
	}
	if len(report.Reclaimed) != 1 {
		t.Fatalf("重试后应回收: %+v", report)
	}
}

// ---------- 快照 ----------

func TestSnapshotRevisionAndDestroySnapshot(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	snap := newFakeSnapshotter(t)
	mgr := newManager(t, backend, store, clock, workspace.WithSnapshotter(snap))
	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}
	h := mustPrepare(t, mgr, spec)
	oldRev := h.Revision()
	oldGen := h.Generation()
	ctx := context.Background()

	manifest, rev, err := h.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("快照清单不合法: %v", err)
	}
	if rev.Seq != oldRev.Seq+1 {
		t.Fatalf("修订代次 = %d，want %d", rev.Seq, oldRev.Seq+1)
	}
	if !rev.Digest.Equal(manifest.Digest) {
		t.Fatalf("修订摘要与清单摘要不一致: %s vs %s", rev.Digest, manifest.Digest)
	}
	if err := artifact.CheckRevision(oldRev, rev); err != nil {
		t.Fatalf("递增修订被 CheckRevision 拒: %v", err)
	}
	if h.Generation() <= oldGen {
		t.Fatalf("快照后句柄代次未前进: %d", h.Generation())
	}
	rec := mustLoad(t, store, spec.ID)
	if rec.Manifest == nil || !rec.Revision.Digest.Equal(manifest.Digest) {
		t.Fatalf("记录未保存快照: %+v", rec)
	}
	// 再来一次：代次严格递增。
	_, rev2, err := h.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rev2.Seq != rev.Seq+1 {
		t.Fatalf("第二次快照代次 = %d，want %d", rev2.Seq, rev.Seq+1)
	}

	// 租约在别的执行体手里时，可写工作区不放行快照。
	if _, err := mgr.Snapshot(ctx, spec.ID, spec.Owner, "exec-2"); !errors.Is(err, workspace.ErrInUse) {
		t.Fatalf("他人快照应拒: %v", err)
	}

	// 销毁快照：先快照再销毁，清单落记录。
	withSnap := baseSpec(workspace.ScopeRun)
	withSnap.ID = "ws-snap-destroy"
	withSnap.Writable = []string{"snapshot-out/"}
	withSnap.Lifecycle.SnapshotOnDestroy = true
	hs := mustPrepare(t, mgr, withSnap)
	if err := hs.Destroy(ctx); err != nil {
		t.Fatalf("销毁快照: %v", err)
	}
	destroyed := mustLoad(t, store, withSnap.ID)
	if !destroyed.Destroyed || destroyed.Manifest == nil {
		t.Fatalf("销毁快照未保存清单: %+v", destroyed)
	}
	if snap.callCount() < 3 {
		t.Fatalf("快照器调用次数 = %d，want >=3", snap.callCount())
	}

	// 声明销毁快照但没有快照器：装配期明确失败。
	without := newManager(t, newFakeBackend(), workspace.NewMemStore(), clock)
	noSnap := baseSpec(workspace.ScopeRun)
	noSnap.Lifecycle.SnapshotOnDestroy = true
	if _, err := without.Prepare(ctx, noSnap); !errors.Is(err, workspace.ErrNoSnapshotter) {
		t.Fatalf("缺快照器应拒: %v", err)
	}
}

func TestSnapshotRejectsInvalidManifest(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	snap := newFakeSnapshotter(t)
	snap.manifest = artifact.Manifest{} // 空清单：Validate 拒收
	mgr := newManager(t, backend, store, clock, workspace.WithSnapshotter(snap))
	h := mustPrepare(t, mgr, baseSpec(workspace.ScopeRun))
	old := h.Revision()
	if _, _, err := h.Snapshot(context.Background()); err == nil {
		t.Fatal("空清单应被拒")
	}
	rec := mustLoad(t, store, h.ID())
	if !rec.Revision.Digest.Equal(old.Digest) || rec.Revision.Seq != old.Seq {
		t.Fatalf("失败快照落了半份修订: %+v", rec.Revision)
	}
}

// ---------- 凭证 ----------

func TestCredentialsAreRefsNotValues(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	resolver := &fakeResolver{env: map[string][]string{
		"token": {"API_TOKEN=super-secret-value"},
	}}
	mgr := newManager(t, backend, store, clock, workspace.WithCredentialResolver(resolver))
	spec := baseSpec(workspace.ScopeRun)
	spec.Env = []string{"CONFIG=base"}
	spec.Credentials = []workspace.CredentialRef{{Ref: "token"}}
	h := mustPrepare(t, mgr, spec)

	env := backend.lastRequest().Env
	joined := strings.Join(env, "\n")
	if !strings.Contains(joined, "API_TOKEN=super-secret-value") || !strings.Contains(joined, "CONFIG=base") {
		t.Fatalf("凭证未注入驻留环境: %v", env)
	}
	// 存储与句柄记录里只有引用，没有解析值。
	view, err := store.View(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "super-secret-value") {
		t.Fatalf("凭证解析值落进了记录: %s", raw)
	}
	hraw, err := json.Marshal(h.Record())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(hraw), "super-secret-value") {
		t.Fatalf("凭证解析值落进了句柄记录: %s", hraw)
	}
	// 冲突错误不携带值。
	changed := spec
	changed.Image = "example/img@sha256:def"
	_, err = mgr.Prepare(context.Background(), changed)
	if !errors.Is(err, workspace.ErrSpecConflict) {
		t.Fatalf("换镜像应 ErrSpecConflict: %v", err)
	}
	if strings.Contains(err.Error(), "super-secret-value") {
		t.Fatalf("错误文案泄露凭证值: %v", err)
	}

	// 声明与凭证解析出同一键 ⇒ 拒绝且不打印值。
	conflict := baseSpec(workspace.ScopeRun)
	conflict.ID = "ws-env-conflict"
	conflict.Env = []string{"API_TOKEN=declared-secret"}
	conflict.Credentials = []workspace.CredentialRef{{Ref: "token"}}
	_, err = mgr.Prepare(context.Background(), conflict)
	if !errors.Is(err, workspace.ErrEnvConflict) {
		t.Fatalf("环境键冲突应拒: %v", err)
	}
	for _, secret := range []string{"super-secret-value", "declared-secret"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("环境冲突错误泄露值 %q: %v", secret, err)
		}
	}
	if !strings.Contains(err.Error(), "API_TOKEN") {
		t.Fatalf("环境冲突错误应点名键: %v", err)
	}

	// 没有解析器 ⇒ 明确拒绝。
	plain := newManager(t, newFakeBackend(), workspace.NewMemStore(), clock)
	if _, err := plain.Prepare(context.Background(), spec); !errors.Is(err, workspace.ErrCredentialResolverMissing) {
		t.Fatalf("缺解析器应拒: %v", err)
	}
}

// ---------- 能力问询 ----------

func TestCapabilities(t *testing.T) {
	clock := newFakeClock()
	ctx := context.Background()

	denied := baseSpec(workspace.ScopeRun)
	denied.Network.Mode = sandbox.EgressDenied
	if _, err := newManager(t, newFakeBackend(), workspace.NewMemStore(), clock).Prepare(ctx, denied); !errors.Is(err, kernelbackend.ErrSilent) {
		t.Fatalf("未声明出站能力应 ErrSilent: %v", err)
	}

	eg := &egressBackend{fakeBackend: newFakeBackend(), mode: sandbox.EgressDenied}
	if _, err := newManager(t, eg, workspace.NewMemStore(), clock).Prepare(ctx, denied); err != nil {
		t.Fatalf("后端能禁网却拒绝: %v", err)
	}

	weak := &egressBackend{fakeBackend: newFakeBackend(), mode: sandbox.EgressUnrestricted}
	if _, err := newManager(t, weak, workspace.NewMemStore(), clock).Prepare(ctx, denied); !errors.Is(err, kernelbackend.ErrNotSatisfied) {
		t.Fatalf("后端只声明不限制应 ErrNotSatisfied: %v", err)
	}

	mem := baseSpec(workspace.ScopeRun)
	mem.Resources.Memory = 1 << 20
	if _, err := newManager(t, newFakeBackend(), workspace.NewMemStore(), clock).Prepare(ctx, mem); !errors.Is(err, kernelbackend.ErrSilent) {
		t.Fatalf("未声明预算能力应 ErrSilent: %v", err)
	}
	if _, err := newManager(t, &capableBackend{fakeBackend: newFakeBackend(), ok: false}, workspace.NewMemStore(), clock).Prepare(ctx, mem); !errors.Is(err, kernelbackend.ErrNotSatisfied) {
		t.Fatalf("后端兜不住内存应 ErrNotSatisfied: %v", err)
	}
	if _, err := newManager(t, &capableBackend{fakeBackend: newFakeBackend(), ok: true}, workspace.NewMemStore(), clock).Prepare(ctx, mem); err != nil {
		t.Fatalf("后端兜得住却拒绝: %v", err)
	}
}

// ---------- 多副本 ----------

func TestMultiReplicaSingleWriter(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr1 := newManager(t, backend, store, clock)
	mgr2 := newManager(t, backend, store, clock)

	spec1 := baseSpec(workspace.ScopeRun)
	spec1.Writable = []string{"out/"}
	spec1.Executor = "exec-1"
	spec2 := spec1
	spec2.Executor = "exec-2"

	start := make(chan struct{})
	type result struct {
		h   *workspace.Handle
		err error
	}
	results := make(chan result, 2)
	var wg sync.WaitGroup
	for _, pair := range []struct {
		mgr  *workspace.Manager
		spec workspace.Spec
	}{{mgr1, spec1}, {mgr2, spec2}} {
		wg.Add(1)
		go func(mgr *workspace.Manager, spec workspace.Spec) {
			defer wg.Done()
			<-start
			h, err := mgr.Prepare(context.Background(), spec)
			results <- result{h: h, err: err}
		}(pair.mgr, pair.spec)
	}
	close(start)
	wg.Wait()
	close(results)

	success, inUse := 0, 0
	for res := range results {
		switch {
		case res.err == nil:
			success++
		case errors.Is(res.err, workspace.ErrInUse):
			inUse++
		default:
			t.Fatalf("意外错误: %v", res.err)
		}
	}
	if success != 1 || inUse != 1 {
		t.Fatalf("并发 Prepare 结果 = success %d / inUse %d，want 1/1", success, inUse)
	}
	if backend.createCount() != 1 {
		t.Fatalf("实际新建会话 = %d，want 1（ExecutionID 幂等对账）", backend.createCount())
	}
	view, err := store.View(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Records) != 1 {
		t.Fatalf("记录数 = %d，want 1", len(view.Records))
	}
}

func TestConcurrentWriteConflictSingleWinner(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr1 := newManager(t, backend, store, clock)
	mgr2 := newManager(t, backend, store, clock)

	a := baseSpec(workspace.ScopeIsolatedWritable)
	a.ID = "ws-a"
	a.Executor = "exec-a"
	a.Writable = []string{"out/"}
	b := baseSpec(workspace.ScopeIsolatedWritable)
	b.ID = "ws-b"
	b.Executor = "exec-b"
	b.Writable = []string{"out/sub/"}

	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, pair := range []struct {
		mgr  *workspace.Manager
		spec workspace.Spec
	}{{mgr1, a}, {mgr2, b}} {
		wg.Add(1)
		go func(mgr *workspace.Manager, spec workspace.Spec) {
			defer wg.Done()
			<-start
			_, err := mgr.Prepare(context.Background(), spec)
			results <- err
		}(pair.mgr, pair.spec)
	}
	close(start)
	wg.Wait()
	close(results)

	success, conflict := 0, 0
	for err := range results {
		switch {
		case err == nil:
			success++
		case errors.Is(err, workspace.ErrWriteConflict):
			conflict++
		default:
			t.Fatalf("意外错误: %v", err)
		}
	}
	if success != 1 || conflict != 1 {
		t.Fatalf("并发重叠可写区结果 = success %d / conflict %d，want 1/1", success, conflict)
	}
	view, err := store.View(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Records) != 1 {
		t.Fatalf("记录数 = %d，want 1（版本 CAS 应让冲突单赢家）", len(view.Records))
	}
}

// ---------- 存储 ----------

func TestMemStoreCASAndCopies(t *testing.T) {
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	mgr := newManager(t, backend, store, clock)
	spec := baseSpec(workspace.ScopeRun)
	spec.Env = []string{"A=1"}
	spec.Writable = []string{"out/"}
	h := mustPrepare(t, mgr, spec)
	rec := mustLoad(t, store, spec.ID)
	_, version, err := store.Load(context.Background(), spec.ID)
	if err != nil {
		t.Fatal(err)
	}

	// 版本不符 ⇒ ErrStale。
	next := rec
	next.Generation = rec.Generation + 1
	if _, err := store.CAS(context.Background(), version+1, rec.Generation, next); !errors.Is(err, workspace.ErrStale) {
		t.Fatalf("版本不符应 ErrStale: %v", err)
	}
	// 代次不符 ⇒ ErrStale。
	badGen := rec
	badGen.Generation = rec.Generation + 2
	if _, err := store.CAS(context.Background(), version, rec.Generation+1, badGen); !errors.Is(err, workspace.ErrStale) {
		t.Fatalf("代次不符应 ErrStale: %v", err)
	}
	// 新建时记录已存在 ⇒ ErrStale。
	create := rec
	create.Generation = 1
	if _, err := store.CAS(context.Background(), version, 0, create); !errors.Is(err, workspace.ErrStale) {
		t.Fatalf("创建条件不成立应 ErrStale: %v", err)
	}

	// Load/View 返回深拷贝：改返回值不影响存储。
	rec.Spec.Env[0] = "HACKED=1"
	rec.Spec.Writable[0] = "hacked/"
	again := mustLoad(t, store, spec.ID)
	if again.Spec.Env[0] != "A=1" || again.Spec.Writable[0] != "out/" {
		t.Fatalf("存储被返回值污染: env=%v writable=%v", again.Spec.Env, again.Spec.Writable)
	}
	view, err := store.View(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	view.Records[0].Spec.Env[0] = "HACKED=2"
	again = mustLoad(t, store, spec.ID)
	if again.Spec.Env[0] != "A=1" {
		t.Fatal("View 未返回深拷贝")
	}

	// 句柄 Record 也是拷贝。
	hr := h.Record()
	hr.Spec.Env[0] = "HACKED=3"
	if h.Record().Spec.Env[0] != "A=1" {
		t.Fatal("Handle.Record 未返回拷贝")
	}
}

// contentSnapshotter 用真实内容计算清单（供 R-04 联调用例）。
type contentSnapshotter struct {
	files map[string][]byte
}

func (s *contentSnapshotter) Snapshot(context.Context, artifact.WorkspaceRef) (artifact.Manifest, error) {
	entries := make([]artifact.Entry, 0, len(s.files))
	for path, content := range s.files {
		entries = append(entries, artifact.Entry{
			Path:   path,
			Digest: artifact.NewDigest(content),
			Size:   int64(len(content)),
		})
	}
	return artifact.NewManifest(entries)
}

// TestSnapshotManifestFeedsArtifactStore 证明工作区快照清单不是第二份格式：
// 条目可直接交给 R-04 的 Artifact Store 登记，登记后的摘要与清单一致。
func TestSnapshotManifestFeedsArtifactStore(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	backend := newFakeBackend()
	store := workspace.NewMemStore()
	files := map[string][]byte{
		"out/report.md": []byte("# report"),
		"out/log.txt":   []byte("log"),
	}
	mgr := newManager(t, backend, store, clock,
		workspace.WithSnapshotter(&contentSnapshotter{files: files}))
	spec := baseSpec(workspace.ScopeRun)
	spec.Writable = []string{"out/"}
	h := mustPrepare(t, mgr, spec)
	manifest, _, err := h.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	artifacts, err := localfs.Open(t.TempDir())
	if err != nil {
		t.Fatalf("localfs.Open: %v", err)
	}
	for _, entry := range manifest.Entries {
		content, ok := files[entry.Path]
		if !ok {
			t.Fatalf("清单条目 %q 没有对应内容", entry.Path)
		}
		ref, err := artifacts.Put(ctx, artifactstore.PutRequest{
			ID:       "snapshot/" + entry.Path,
			Meta:     artifactstore.Meta{Kind: "workspace-file"},
			Producer: artifact.Producer{ExecutionID: h.ID(), AttemptID: h.Generation()},
		}, bytes.NewReader(content))
		if err != nil {
			t.Fatalf("Artifact Store Put(%s): %v", entry.Path, err)
		}
		if !ref.Digest.Equal(entry.Digest) {
			t.Fatalf("登记摘要与清单不一致: %s vs %s", ref.Digest, entry.Digest)
		}
		stat, err := artifacts.Stat(ctx, ref)
		if err != nil {
			t.Fatalf("Artifact Store Stat(%s): %v", entry.Path, err)
		}
		if len(stat.Manifest.Entries) != 1 || !stat.Manifest.Entries[0].Digest.Equal(entry.Digest) {
			t.Fatalf("登记清单与工作区清单不一致: %+v", stat.Manifest)
		}
	}
}
