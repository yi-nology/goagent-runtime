// mountpolicy_test.go —— 挂载白名单（issue #187）的回归面，与判据同文件放置。

package containerbackend

import (
	"context"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
)

// TestDockerMountPolicy 挂载白名单的回归面（issue #187）。
//
// 反面（攻击形态必须被创建阶段拦下，且不触达引擎）与正面（白名单内照常）
// 两面都钉：缺了反面，策略形同虚设；缺了正面，宿主会把白名单当摆设拆掉。
func TestDockerMountPolicy(t *testing.T) {
	denied := func(t *testing.T, d *Docker, f *fakeEngine, m backend.Mount) {
		t.Helper()
		res, err := d.Exec(context.Background(), backend.Job{Image: "img", Mounts: []backend.Mount{m}})
		if err == nil {
			t.Fatalf("挂载 %+v 必须被拒绝（res=%+v）", m, res)
		}
		if !kerrors.Is(err, ErrMountDenied) {
			t.Fatalf("期望 ErrMountDenied，得到 %v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createReqs) != 0 {
			t.Fatalf("策略拒绝必须先于引擎调用（createReqs=%d）", len(f.createReqs))
		}
	}

	// ── 反面：攻击形态 ──
	t.Run("缺省策略（未装配白名单）：一切挂载拒绝", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL)) // 不装配策略 = 空白名单
		denied(t, d, f, backend.Mount{Source: "/src", Target: "/dst", ReadOnly: true})
	})

	t.Run("挂 docker.sock：拒绝（断网隔离可被它整个绕开）", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL), WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}))
		denied(t, d, f, backend.Mount{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock", ReadOnly: true})
	})

	t.Run("白名单外目录（/etc）：拒绝", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL), WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}))
		denied(t, d, f, backend.Mount{Source: "/etc", Target: "/etc", ReadOnly: true})
	})

	t.Run("读写挂载而策略未放开：拒绝（缺省只读）", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL), WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}))
		denied(t, d, f, backend.Mount{Source: "/src", Target: "/dst"})
	})

	t.Run("Target 注入 bind 选项（:rw）：拒绝", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL),
			WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}, AllowWritable: true}))
		denied(t, d, f, backend.Mount{Source: "/src", Target: "/dst:ro,rw"})
	})

	t.Run("相对来源（命名卷形态，绕开宿主路径控制）：拒绝", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL),
			WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}, AllowWritable: true}))
		denied(t, d, f, backend.Mount{Source: "mydata", Target: "/dst", ReadOnly: true})
	})

	t.Run("前缀串接不在子树内（/secret2 ≠ /secret 子树）：拒绝", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL), WithMountPolicy(MountPolicy{AllowedSources: []string{"/secret"}}))
		denied(t, d, f, backend.Mount{Source: "/secret2", Target: "/dst", ReadOnly: true})
	})

	// ── 正面：合法形态照常 ──
	t.Run("白名单目录 + ReadOnly：通过且 bind 落 :ro", func(t *testing.T) {
		f := &fakeEngine{}
		d := newFake(t, f) // newFake 装配 /src 白名单
		res, err := d.Exec(context.Background(), backend.Job{
			Image:  "img",
			Mounts: []backend.Mount{{Source: "/src", Target: "/dst", ReadOnly: true}},
		})
		if err != nil || !res.OK {
			t.Fatalf("白名单内只读挂载必须通过：err=%v res=%+v", err, res)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createReqs) != 1 || len(f.createReqs[0].HostConfig.Binds) != 1 ||
			f.createReqs[0].HostConfig.Binds[0] != "/src:/dst:ro" {
			t.Fatalf("bind 声明漂移：%+v", f.createReqs)
		}
	})

	t.Run("白名单子树内的子目录：通过", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL), WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}))
		if _, err := d.Exec(context.Background(), backend.Job{
			Image:  "img",
			Mounts: []backend.Mount{{Source: "/src/work/asset", Target: "/in", ReadOnly: true}},
		}); err != nil {
			t.Fatalf("子树内路径必须通过：%v", err)
		}
	})

	t.Run("AllowWritable 放开后读写挂载：通过且引擎侧无 :ro", func(t *testing.T) {
		f := &fakeEngine{}
		srv := httptest.NewServer(f.handler())
		t.Cleanup(srv.Close)
		d := NewDocker(WithEndpoint(srv.URL),
			WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}, AllowWritable: true}))
		if _, err := d.Exec(context.Background(), backend.Job{
			Image:  "img",
			Mounts: []backend.Mount{{Source: "/src", Target: "/dst"}},
		}); err != nil {
			t.Fatalf("放开读写后必须通过：%v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.createReqs) != 1 || f.createReqs[0].HostConfig.Binds[0] != "/src:/dst" {
			t.Fatalf("读写 bind 声明漂移：%+v", f.createReqs)
		}
	})
}

// TestMountPolicyWindowsHostBoundary 平台边界声明与错误文案（issue #135）。
//
// 判据**不动**（fail-closed 正确）：Windows 宿主路径（盘符 "C:\data"）仍被
// 一票拒绝。补的是两件事：
//
//  1. 边界声明（静态）：MountPolicy 注释与包文档写明「本后端面向 Linux
//     引擎，Windows 宿主路径不支持挂载」——平台边界没声明，宿主只能从
//     错误文案里猜「是不是我写错了」；
//  2. 错误文案（动态）：Windows 宿主上补一句平台提示——原来那条「含『:』」
//     的错误把真实原因（平台不支持）说成了声明含冒号（误导）。
//
// 反向验证：把 windowsHostHint 改回恒返回空串（修前的形态）⇒ 本用例
// 转红，报错文本即 issue 描述的「拿不到平台边界」形态。
func TestMountPolicyWindowsHostBoundary(t *testing.T) {
	t.Run("判据不动：Windows 宿主路径照旧拒绝（fail-closed）", func(t *testing.T) {
		f := &fakeEngine{}
		d := newFake(t, f)
		_, err := d.Exec(context.Background(), backend.Job{
			Image:  "img",
			Mounts: []backend.Mount{{Source: `C:\data`, Target: "/data", ReadOnly: true}},
		})
		if err == nil || !kerrors.Is(err, ErrMountDenied) {
			t.Fatalf("Windows 宿主路径仍须被拒绝（fail-closed 不动）：%v", err)
		}
		if !strings.Contains(err.Error(), "含「:」") {
			t.Fatalf("「:」形态的命中文案必须保留（两种形态要能分辨）：%v", err)
		}
		// 宿主在 Windows 上时，错误文案必须把「平台不支持」写出来（真实
		// 原因不是声明含冒号）。Linux 宿主上这条提示不出现（静态声明在
		// MountPolicy 注释与包文档里）。
		if runtime.GOOS == "windows" && !strings.Contains(err.Error(), "Windows 宿主路径不受支持") {
			t.Fatalf("Windows 宿主上的错误文案必须点明平台边界：%v", err)
		}
	})

	t.Run("Windows 宿主上必须补平台提示（真实原因不是声明含冒号）", func(t *testing.T) {
		hint := windowsHostHint("windows")
		if hint == "" {
			t.Fatal("Windows 宿主上必须补平台提示（真实原因是平台不支持，不是声明含冒号）")
		}
		if !strings.Contains(hint, "Windows") || !strings.Contains(hint, "不受支持") {
			t.Fatalf("平台提示必须点明平台边界：%q", hint)
		}
	})

	t.Run("非 Windows 宿主不加平台噪声", func(t *testing.T) {
		if h := windowsHostHint("linux"); h != "" {
			t.Fatalf("Linux 宿主上不得追加 Windows 噪声：%q", h)
		}
	})

	t.Run("两种命中形态可分辨（盘符含「:」 vs 相对路径非绝对）", func(t *testing.T) {
		f := &fakeEngine{}
		d := newFake(t, f)
		_, err := d.Exec(context.Background(), backend.Job{
			Image:  "img",
			Mounts: []backend.Mount{{Source: "reldata", Target: "/data", ReadOnly: true}},
		})
		if err == nil || !kerrors.Is(err, ErrMountDenied) {
			t.Fatalf("相对来源仍须被拒绝：%v", err)
		}
		if !strings.Contains(err.Error(), "不是绝对路径") {
			t.Fatalf("非绝对路径形态必须与「含冒号」形态可分辨：%v", err)
		}
	})
}

