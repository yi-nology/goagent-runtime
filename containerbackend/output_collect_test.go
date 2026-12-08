package containerbackend

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// 本文件是「输出收集面」的判据面（issue #131）：
//
//  1. k8s exec 的帧长闸（帧头长度是线上值，没有闸 ⇒ 一个垃圾长度即巨分配）；
//  2. Docker 一步式墙钟超时时，已产出的输出要带回来（与会话面同一兑现面）；
//  3. 会话面「输出无上限」的声明（文档面，无 MaxBytes 字段）。

// wsFrame 造一帧（服务端→客户端：未掩码）。
func wsFrame(op byte, payload []byte) []byte {
	out := []byte{0x80 | op}
	switch n := len(payload); {
	case n < 126:
		out = append(out, byte(n))
	case n <= 0xffff:
		out = append(out, 126, byte(n>>8), byte(n))
	default:
		out = append(out, 127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		out = append(out, ext[:]...)
	}
	return append(out, payload...)
}

// wsFrameLenHdr 造一个**只有帧头**的坏帧：长度字段是线上值，载荷缺失。
// ext=true 走 127 形态（8 字节长度），否则走 126 形态（2 字节长度）。
func wsFrameLenHdr(op byte, length uint64, ext bool) []byte {
	out := []byte{0x80 | op}
	if ext {
		out = append(out, 127)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], length)
		return append(out, b[:]...)
	}
	out = append(out, 126)
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], uint16(length))
	return append(out, b[:]...)
}

// rwCloser 把只读字节流包成 io.ReadWriteCloser（k8sPumpExec 的入参形态）。
type rwCloser struct{ *bytes.Reader }

func (rwCloser) Write(p []byte) (int, error) { return len(p), nil }
func (rwCloser) Close() error                { return nil }

// TestK8sReadFrameLengthGate 帧长闸：超限按协议错误断链（不分配、不截断）。
func TestK8sReadFrameLengthGate(t *testing.T) {
	t.Run("正常帧：照读", func(t *testing.T) {
		conn := bytes.NewReader(wsFrame(0x2, []byte("hello")))
		fin, op, payload, err := k8sReadFrame(conn)
		if err != nil {
			t.Fatalf("正常帧不该报错: %v", err)
		}
		if !fin || op != 0x2 || string(payload) != "hello" {
			t.Fatalf("帧解析不对: fin=%v op=%x payload=%q", fin, op, payload)
		}
	})
	t.Run("127 形态：长度越界 ⇒ 协议错误", func(t *testing.T) {
		// 线上值 2^63 ⇒ int64 转换翻负（负长度同样要拦，否则 make 直接 panic）。
		conn := bytes.NewReader(wsFrameLenHdr(0x2, 1<<63, true))
		_, _, _, err := k8sReadFrame(conn)
		if err == nil {
			t.Fatal("越界帧长必须报错（不得触发巨分配）")
		}
		if !kerrors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("须是 ErrFrameTooLarge，got %v", err)
		}
	})
	t.Run("127 形态：超上限 ⇒ 协议错误", func(t *testing.T) {
		conn := bytes.NewReader(wsFrameLenHdr(0x2, uint64(k8sMaxFrameSize)+1, true))
		_, _, _, err := k8sReadFrame(conn)
		if err == nil || !kerrors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("超上限帧长必须报 ErrFrameTooLarge，got %v", err)
		}
	})
	t.Run("126 形态：最大 65535 不受闸误伤", func(t *testing.T) {
		// 126 形态最多承载 65535 字节 ⇒ 永远在闸内；缺载荷是 I/O 错，
		// 不是协议违规（别把正常帧判成坏帧）。
		conn := bytes.NewReader(wsFrameLenHdr(0x2, 65535, false))
		_, _, _, err := k8sReadFrame(conn)
		if kerrors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("126 形态不该被帧长闸拦下，got %v", err)
		}
	})
}

// TestK8sPumpExecProtocolErrorPropagates 协议违规要**带出原因**，不混成
// 「连接断 = 未收到终态」。
func TestK8sPumpExecProtocolErrorPropagates(t *testing.T) {
	conn := rwCloser{bytes.NewReader(wsFrameLenHdr(0x2, 1<<63, true))}
	_, _, _, err := k8sPumpExec(context.Background(), conn)
	if err == nil {
		t.Fatal("帧长越界必须上抛（不得混成「未收到终态」）")
	}
	if !kerrors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("须是 ErrFrameTooLarge，got %v", err)
	}
}

// TestDockerExecWallClockKeepsProducedOutput 一步式墙钟超时时，已产出的
// 输出要带回来——与会话面「已收到的输出原样带回」同一兑现面。
//
// 反向验证：撤掉超时分支里的读日志 ⇒ 本用例转红（stdout 为空）。
func TestDockerExecWallClockKeepsProducedOutput(t *testing.T) {
	f := &fakeEngine{waitDelay: 5 * time.Second}
	f.logsRaw = frame(1, "超时前的输出\n")
	d := newFake(t, f)

	res, err := d.Exec(context.Background(), backend.Job{
		Image:  "img",
		Budget: sandbox.Budget{WallClock: 50 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("墙钟超时应记作业失败而非引擎故障: %v", err)
	}
	if res.OK {
		t.Fatal("超时不得算成功")
	}
	if !strings.Contains(res.Stdout, "超时前的输出") {
		t.Fatalf("超时前已产出的输出必须带回，stdout=%q", res.Stdout)
	}
	if !strings.Contains(res.Stderr, "wall clock") && !strings.Contains(res.Stderr, "墙钟") {
		t.Fatalf("stderr 须保留墙钟标记，got %q", res.Stderr)
	}
	detail, _ := res.Detail.(map[string]any)
	if detail == nil || detail["budget_exceeded"] != "wall_clock" {
		t.Fatalf("预算标记缺失: %+v", res.Detail)
	}
}

// TestDockerExecWallClockRecoversStderr 容器 stderr 也要带回（与 stdout 同面）。
func TestDockerExecWallClockRecoversStderr(t *testing.T) {
	f := &fakeEngine{waitDelay: 5 * time.Second}
	f.logsRaw = frame(2, "超时前的报错\n")
	d := newFake(t, f)

	res, err := d.Exec(context.Background(), backend.Job{
		Image:  "img",
		Budget: sandbox.Budget{WallClock: 50 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("墙钟超时应记作业失败而非引擎故障: %v", err)
	}
	if !strings.Contains(res.Stderr, "超时前的报错") {
		t.Fatalf("超时前已产出的 stderr 必须带回，stderr=%q", res.Stderr)
	}
}

var _ io.Reader = (*bytes.Reader)(nil)
