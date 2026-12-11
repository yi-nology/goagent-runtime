package workspace_test

import (
	"testing"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	kernelbackend "github.com/yi-nology/goagent-kernel/backend"

	"github.com/yi-nology/goagent-runtime/workspace"
)

func baseSpec(scope workspace.Scope) workspace.Spec {
	spec := workspace.Spec{
		ID:       "ws-1",
		Scope:    scope,
		Owner:    "run-1",
		Executor: "exec-1",
		Image:    "example/img@sha256:abc",
		WorkDir:  "/work",
		Lifecycle: workspace.Lifecycle{
			TTL: time.Hour,
		},
	}
	switch scope {
	case workspace.ScopeSharedReadOnly:
		spec.Mounts = []kernelbackend.Mount{{Source: "/evidence", Target: "/work", ReadOnly: true}}
		spec.ReadOnly = []string{"input/"}
	case workspace.ScopeIsolatedWritable:
		spec.Writable = []string{"out/"}
	}
	return spec
}

func TestAllScopesAreValid(t *testing.T) {
	scopes := workspace.AllScopes()
	if len(scopes) != 5 {
		t.Fatalf("作用域数 = %d，want 5", len(scopes))
	}
	seen := map[workspace.Scope]bool{}
	for _, s := range scopes {
		if !s.Valid() {
			t.Fatalf("作用域 %q 未通过 Valid", s)
		}
		if seen[s] {
			t.Fatalf("作用域 %q 重复", s)
		}
		seen[s] = true
	}
	if workspace.Scope("bogus").Valid() {
		t.Fatal("词表外作用域被判合法")
	}
	for _, p := range []workspace.ReusePolicy{workspace.ReuseAuto, workspace.ReuseAlways, workspace.ReuseNever, ""} {
		if !p.Valid() {
			t.Fatalf("复用策略 %q 未通过 Valid", p)
		}
	}
	if workspace.ReusePolicy("bogus").Valid() {
		t.Fatal("词表外复用策略被判合法")
	}
}

// TestSpecValidateRejectsBadIdentity #223：身份串判据冻结用例（判据随 stringx 收编迁入）。
//
// 判据逐字不变：空串 / 含首尾空白 / 含换行或 NUL 一律拒收（ErrInvalidSpec）。
// 冻结点：判据迁到上游后，本仓不得再各自复刻一份判据，也不得悄悄放松。
func TestSpecValidateRejectsBadIdentity(t *testing.T) {
	for _, bad := range []string{"", "   ", " ws-1", "ws-1 ", "ws\n1", "ws\r1", "ws\x001"} {
		spec := baseSpec(workspace.ScopeSharedReadOnly)
		spec.ID = bad
		err := spec.Validate()
		if err == nil {
			t.Fatalf("非法身份串 %q 应被拒", bad)
		}
		if !errors.Is(err, workspace.ErrInvalidSpec) {
			t.Fatalf("非法身份串 %q 的错误应是 ErrInvalidSpec，实得 %v", bad, err)
		}
	}
}

func TestSpecValidateAllScopes(t *testing.T) {
	for _, scope := range workspace.AllScopes() {
		if err := baseSpec(scope).Validate(); err != nil {
			t.Fatalf("作用域 %q 的合法声明被拒: %v", scope, err)
		}
	}
}

func TestSpecValidateRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*workspace.Spec)
		want   error
	}{
		{"空 ID", func(s *workspace.Spec) { s.ID = " " }, workspace.ErrInvalidSpec},
		{"空作用域", func(s *workspace.Spec) { s.Scope = "" }, workspace.ErrInvalidSpec},
		{"词表外作用域", func(s *workspace.Spec) { s.Scope = "bogus" }, workspace.ErrInvalidSpec},
		{"空归属", func(s *workspace.Spec) { s.Owner = "" }, workspace.ErrInvalidSpec},
		{"空执行体", func(s *workspace.Spec) { s.Executor = "" }, workspace.ErrInvalidSpec},
		{"换行执行体", func(s *workspace.Spec) { s.Executor = "a\nb" }, workspace.ErrInvalidSpec},
		{"空镜像", func(s *workspace.Spec) { s.Image = "" }, workspace.ErrInvalidSpec},
		{"非法环境项", func(s *workspace.Spec) { s.Env = []string{"NO_EQUALS"} }, workspace.ErrInvalidSpec},
		{"重复环境键", func(s *workspace.Spec) { s.Env = []string{"A=1", "A=2"} }, workspace.ErrInvalidSpec},
		{"环境键空白", func(s *workspace.Spec) { s.Env = []string{" A=1"} }, workspace.ErrInvalidSpec},
		{"挂载缺端点", func(s *workspace.Spec) {
			s.Mounts = []kernelbackend.Mount{{Source: "/s"}}
		}, workspace.ErrInvalidSpec},
		{"负内存", func(s *workspace.Spec) { s.Resources.Memory = -1 }, workspace.ErrInvalidSpec},
		{"负 TTL", func(s *workspace.Spec) { s.Lifecycle.TTL = -time.Second }, workspace.ErrInvalidSpec},
		{"词表外复用", func(s *workspace.Spec) { s.Lifecycle.Reuse = "bogus" }, workspace.ErrInvalidSpec},
		{"词表外出站", func(s *workspace.Spec) { s.Network.Mode = sandbox.EgressMode(99) }, workspace.ErrInvalidSpec},
		{"网络白名单", func(s *workspace.Spec) { s.Network.Allow = []string{"x"} }, workspace.ErrUnsupportedNetworkAllow},
		{"空凭证", func(s *workspace.Spec) { s.Credentials = []workspace.CredentialRef{{}} }, workspace.ErrInvalidSpec},
		{"重复凭证", func(s *workspace.Spec) {
			s.Credentials = []workspace.CredentialRef{{Ref: "a"}, {Ref: "a"}}
		}, workspace.ErrInvalidSpec},
		{"绝对可写路径", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeRun
			s.Writable = []string{"/abs/"}
		}, workspace.ErrInvalidSpec},
		{"穿出工作区", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeRun
			s.Writable = []string{"../escape/"}
		}, workspace.ErrInvalidSpec},
		{"只读与可写重叠", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeRun
			s.Writable = []string{"shared/"}
			s.ReadOnly = []string{"shared/file"}
		}, workspace.ErrInvalidSpec},
		{"共享只读声明可写区", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeSharedReadOnly
			s.Writable = []string{"out/"}
		}, workspace.ErrScopeViolation},
		{"共享只读有可写挂载", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeSharedReadOnly
			s.Mounts = []kernelbackend.Mount{{Source: "/s", Target: "/t"}}
		}, workspace.ErrScopeViolation},
		{"隔离可写没有可写区", func(s *workspace.Spec) {
			s.Scope = workspace.ScopeIsolatedWritable
			s.Writable = nil
		}, workspace.ErrScopeViolation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec(workspace.ScopeRun)
			tc.mutate(&spec)
			err := spec.Validate()
			if !errors.Is(err, tc.want) {
				t.Fatalf("错误 = %v，want %v", err, tc.want)
			}
		})
	}
}

func TestFingerprintStableAndSensitive(t *testing.T) {
	spec := baseSpec(workspace.ScopeRun)
	spec.Env = []string{"B=2", "A=1"}
	spec.Credentials = []workspace.CredentialRef{{Ref: "z"}, {Ref: "a"}}
	spec.Writable = []string{"out/b/", "out/a/"}
	spec.Network.Mode = sandbox.EgressDenied

	a, err := spec.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	// 顺序不同、语义相同 ⇒ 同一指纹。
	shuffled := spec
	shuffled.Env = []string{"A=1", "B=2"}
	shuffled.Credentials = []workspace.CredentialRef{{Ref: "a"}, {Ref: "z"}}
	shuffled.Writable = []string{"out/a/", "out/b/"}
	b, err := shuffled.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if !a.Equal(b) {
		t.Fatalf("语义相同的声明指纹不同: %s vs %s", a, b)
	}
	// 生命周期不参与指纹。
	withTTL := spec
	withTTL.Lifecycle.TTL = 2 * time.Hour
	withTTL.Lifecycle.Reuse = workspace.ReuseNever
	withTTL.Lifecycle.SnapshotOnDestroy = true
	c, err := withTTL.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if !a.Equal(c) {
		t.Fatalf("生命周期配置不该改变环境指纹: %s vs %s", a, c)
	}
	// 环境变量变化 ⇒ 指纹变化。
	changed := spec
	changed.Env = []string{"A=1", "B=3"}
	d, err := changed.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if a.Equal(d) {
		t.Fatal("环境变量变化未改变指纹")
	}
	// 挂载顺序参与指纹（挂载可能有层次语义）。
	m1 := spec
	m1.Mounts = []kernelbackend.Mount{{Source: "/a", Target: "/x"}, {Source: "/b", Target: "/x/sub"}}
	e, _ := m1.Fingerprint()
	m2 := spec
	m2.Mounts = []kernelbackend.Mount{{Source: "/b", Target: "/x/sub"}, {Source: "/a", Target: "/x"}}
	f, _ := m2.Fingerprint()
	if e.Equal(f) {
		t.Fatal("挂载顺序变化未改变指纹（保守判据应视为不同环境）")
	}
}
