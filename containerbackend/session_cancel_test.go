// session_cancel_test.go —— issue #122：会话 Exec 的调用方取消必须关流。
//
// 判据先于实现：hijack（Docker）与 websocket（K8s）的**读侧不随 ctx 取消
// 传播** ⇒ 取消必须由 watcher 显式关流传到流，否则 Exec 挂死到**远端进程
// 自己退出**为止（无墙钟预算时无限期）。externalharness.Executor 的「取消
// 由执行器收场」承诺对容器会话后端必须成立。
//
// 替身纪律：本文件的流是「Read 永久阻塞、只有 Close 能醒」的真实形态
// （fakeDockerHost 的 hang / fakeKube 的 sessExecHang）——早期那种
// 「<-ctx.Done() 立即返回」的 fakeSession 替身会把「取消不传播」的病灶
// 整个抹掉（issue 原文的「测试掩盖」）。
//
// 反向验证：去掉 watcher 的「取消 ⇒ 关流」分支（或退回「没有墙钟就没有
// watcher」）⇒ 用例转红：Exec 在有限时间内不返回（挂死到远端退出）。
package containerbackend

import (
	"context"
	"testing"
	"time"

	kerrors "github.com/oekit/pkg/errors"
)

// cancelGrace 取消前的收口时间：让客户端把 101 应答收完、真正进入**读侧
// 阻塞**——取消必须落在读侧（落在「请求在途」是另一条路：那是请求失败，
// 不是「取消不传播」的病灶）。
const cancelGrace = 150 * time.Millisecond

// waitDockerStream 等 hijack 流真的建立（调用进到读侧）——不靠 sleep 猜时机。
func waitDockerStream(t *testing.T, f *fakeDockerHost) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if f.snapshot().execStreams > 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("exec 的 hijack 流未在期限内建立（调用没进到读侧）")
}

// TestDockerSessionCancelClosesStream 调用方取消 ⇒ Exec 在有限时间内返回
// cancelled（不是传输故障、也不是挂死到远端进程自然退出）。
func TestDockerSessionCancelClosesStream(t *testing.T) {
	f := &fakeDockerHost{hang: true} // 挂住不给 EOF：只有 Close 能醒
	d := newFakeDockerSession(t, f)
	s, err := d.Create(context.Background(), SessionSpec{Image: "img"})
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, execErr := s.Exec(ctx, SessionCall{Args: []string{"sleep", "100"}})
		done <- execErr
	}()
	waitDockerStream(t, f) // 101 应答已发出
	time.Sleep(cancelGrace) // 等客户端进入读侧阻塞
	cancel()
	select {
	case execErr := <-done:
		if !kerrors.Is(execErr, context.Canceled) {
			t.Fatalf("取消必须以 cancelled 收场（不得是传输故障/终态不可判）：%v", execErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("调用方取消后 Exec 必须在有限时间内返回（不得挂死到远端进程自然退出）")
	}
}

// TestK8sSessionCancelClosesStream 同款：apiserver 的 websocket 通道读侧
// 不随 ctx 取消传播 ⇒ 取消必须显式关连接。
func TestK8sSessionCancelClosesStream(t *testing.T) {
	f := &fakeKube{sessExecHang: true} // 挂住不给终态：只有 Close 能醒
	k := newFakeK8sSession(t, f)
	s, err := k.Create(context.Background(), runSessionCreate(""))
	if err != nil {
		t.Fatalf("Create 失败：%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, execErr := s.Exec(ctx, SessionCall{Args: []string{"sleep", "100"}})
		done <- execErr
	}()
	deadline := time.Now().Add(3 * time.Second)
	for f.sessSnapshot().execUpg == 0 { // 等 websocket 通道真的升级
		if time.Now().After(deadline) {
			t.Fatal("exec 通道未在期限内升级（调用没进到读侧）")
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(cancelGrace) // 等客户端进入读侧阻塞
	cancel()
	select {
	case execErr := <-done:
		if !kerrors.Is(execErr, context.Canceled) {
			t.Fatalf("取消必须以 cancelled 收场（不得是传输故障/终态不可判）：%v", execErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("调用方取消后 Exec 必须在有限时间内返回（不得挂死到远端进程自然退出）")
	}
}
