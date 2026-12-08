// k8sjobsessionexec.go —— 会话驻留 Pod 的执行通道：apiserver exec 子资源
// 的 websocket 管道（v4.channel.k8s.io，kubectl exec 的同一线上契约）。
//
// # 为什么手写 websocket 而不引 client-go
//
// 与一步式同一手法：stdlib net/http 直连 kube-apiserver，不引 client-go
// （依赖图追着 K8s 版本跑，还会把集群凭据形态带进本仓依赖面）。Go 的
// http.Client 对 101 Switching Protocols 应答把底层连接作为
// io.ReadWriteCloser 暴露在 resp.Body 上——升级握手、帧收发都落在 stdlib
// 能力之内；本文件补的只有 RFC 6455 的帧编解码（客户端帧必须掩码）与
// v4 通道的语义（首字节 = 通道号，关闭帧带 JSON Status）。
//
// # v4.channel.k8s.io 的通道词表（线上契约）
//
//   - 数据帧：首字节为通道号，其余为载荷——0=stdin、1=stdout、2=stderr、
//     3=API 错误通道（kubectl 的 "Error" 前缀来源）；
//   - 关闭帧：标准 websocket close（opcode 0x08），载荷首字节 0xFF 标记
//     「通道表关闭」，其后是 JSON Status（Success / Failure，非零退出走
//     reason=NonZeroExitCode，退出码在 message 里——apiserver 的线上
//     形态，kubectl 同样从 message 里解析它）；
//   - 客户端须对发出的全部帧掩码（RFC 6455 强制）；本实现只发 pong 与
//     close（不喂 stdin——会话调用没有交互输入面）。
package containerbackend

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
)

// k8sExecSubprotocol 本实现认的 exec 子协议（v4.channel.k8s.io，K8s 1.16+
// 可用；apiserver 与 kubectl 的公共交集，非 stable 的 v5 不假设）。
const k8sExecSubprotocol = "v4.channel.k8s.io"

// k8sMaxFrameSize 单帧载荷上限（字节）——帧长闸。
//
// 为什么必须有：websocket 帧头的长度是**线上值**，直取即 make([]byte, length)
// ⇒ 帧错位 / 服务端异常时一个垃圾长度就能触发巨分配（OOM/崩溃，issue #131
// 的 P0）。同文件里错误消息路径用 LimitReader(1<<12) 克制作风，读取面同样
// 该有闸。
//
// 取 8 MiB：apiserver 转发 exec 输出是**分片**的（单帧远小于此），真正的大
// 输出在调用方侧是多帧累积——单帧不必承载巨量数据；而 8 MiB 的一次分配仍
// 是可接受的量级。
const k8sMaxFrameSize = 8 << 20

// ErrFrameTooLarge 远端帧长越界（协议违规）：按协议错误断链——不分配、不
// 截断（截断会把「坏帧」伪装成「短输出」）。
var ErrFrameTooLarge = errors.New("containerbackend: k8s exec 帧长越界")

// websocket 的固定魔数（RFC 6455 握手应答的 Accept 键材料）。
const wsGUID = "258EAFA9-E914-47DA-95CA-C5AB0DC85B11"

// k8sExecStatus exec 子资源关闭帧携带的 JSON Status（apimachinery Status
// 的本实现切片；退出码不在字段里，藏在 NonZeroExitCode 的 message 中）。
type k8sExecStatus struct {
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	Code    int    `json:"code"`
}

// execInSessionPod 在驻留 Pod 内执行一次调用（k8sSession.Exec 的实体）。
//
// 判据：Status=Success ⇒ Result{OK:true}；NonZeroExitCode ⇒
// Result{OK:false, ExitCode=N}（N 从 message 解析，解析不出按不可知 = -1
// 处理，不谎报 0）；其余 Failure（API 错误通道带来的）⇒ Result{OK:false,
// ExitCode=-1}，Status 的 message 归入 stderr；墙钟到点 ⇒ 客户端收场
// （见 k8sSession.Exec 的边界声明）；流断无终态 ⇒ 基础设施故障。
func (k *K8sJob) execInSessionPod(ctx context.Context, ns, pod, container string, call SessionCall) (backend.Result, error) {
	conn, err := k.dialExec(ctx, ns, pod, container, call.Args)
	if err != nil {
		return backend.Result{}, err
	}

	// watcher **总是**挂（issue #122）：websocket 通道的读侧不随 ctx 取消
	// 传播 ⇒ 调用方取消时必须由 watcher 显式关连接让读侧醒，否则 Exec 挂死
	// 到**远端进程自己退出**为止。墙钟 == 0 时不设定时器、只听 Done——
	// 原来「没有墙钟就没有 watcher」⇒ 取消完全无效（无限期挂死）。
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	watcherDone := make(chan struct{})
	deadline := call.Budget.WallClock
	// 收流收场（走 GoSafeLabeled：带任务归属标签）。
	async.GoSafeLabeled("containerbackend.k8sjobsession_wallclock", func() {
		defer close(watcherDone)
		var timer *time.Timer
		var tick <-chan time.Time
		if deadline > 0 {
			timer = time.NewTimer(deadline)
			defer timer.Stop()
			tick = timer.C
		}
		select {
		case <-tick:
			// 墙钟到点：先取消再关连接——读侧醒来即见已定案的判据（cancel
			// 与 close 之间的竞态会误判成传输故障——一步式路径的同款实录）。
			cancel(errWallClock)
			_ = conn.Close()
		case <-runCtx.Done():
			// 调用方取消：判据已由上游 ctx 定案（取消），这里只负责把取消
			// **传到流**（关连接让读侧醒）——不重新定案（重新定案会与 close
			// 的竞态会误判成传输故障）。
			_ = conn.Close()
		}
	})
	defer func() { cancel(errWallClock); <-watcherDone }() // 收口：确保 watcher 停下

	st, stdout, stderr, evErr := k8sPumpExec(runCtx, conn)
	if evErr != nil {
		_ = conn.Close()
		return backend.Result{}, evErr
	}
	_ = conn.Close()

	detail := sessionDetail("pod", pod, call.CallID)
	if facts := k8sAttachEgressFacts(k, backend.Result{}, k.verifiedOrNone()); facts.Detail != nil {
		for key, v := range facts.Detail.(map[string]any) {
			detail[key] = v
		}
	}

	if errors.Is(context.Cause(runCtx), errWallClock) {
		// 预算收场：已收到的输出原样带回，预算标记进 Detail（不采信 Status）。
		if stderr != "" {
			stderr += "\n"
		}
		stderr += errWallClock.Error()
		detail["budget_exceeded"] = "wall_clock"
		return backend.Result{OK: false, Stdout: stdout, Stderr: stderr, Detail: detail}, nil
	}
	if runCtx.Err() != nil {
		// 调用方取消（issue #122）：判据已定（取消），不是「通道断开」的
		// 不可判——收场走取消，让上层按取消归类。已收到的输出原样带回。
		return backend.Result{Stdout: stdout, Stderr: stderr, ExitCode: -1, Detail: detail},
			errors.Wrap(runCtx.Err(), "containerbackend: 会话调用被调用方中止（取消/截止）")
	}
	if st == nil {
		// 连接断了而没等到终态 Status：调用是否跑完不可判（基础设施故障，
		// 与 OpenSandbox 的「流未见终态」同一判据）。
		return backend.Result{}, errors.Wrap(ErrAPICall,
			"containerbackend: exec 通道断开且未见终态 Status——调用是否跑完不可判")
	}
	switch {
	case st.Status == "Success":
		return backend.Result{OK: true, ExitCode: 0, Stdout: stdout, Stderr: stderr, Detail: detail}, nil
	case st.Reason == "NonZeroExitCode":
		code, ok := parseExitCode(st.Message)
		if !ok {
			code = -1 // 不谎报 0：message 里解析不出退出码就承认不可知
		}
		return backend.Result{OK: false, ExitCode: code, Stdout: stdout, Stderr: stderr, Detail: detail}, nil
	default:
		if stderr != "" {
			stderr += "\n"
		}
		stderr += "apiserver: " + strings.TrimSpace(st.Message)
		return backend.Result{OK: false, ExitCode: -1, Stdout: stdout, Stderr: stderr, Detail: detail}, nil
	}
}

// dialExec 建立 exec 子资源的 websocket 通道。
//
// 请求面：GET（apiserver 两种动词都收，kubectl 用 POST——本实现用 GET，
// 让「命令在查询串里」的形态与 SPDY 时代契约一致）到
// /api/v1/namespaces/{ns}/pods/{pod}/exec，argv 走重复的 command 查询参数；
// Upgrade 握手头 + Sec-WebSocket-Protocol: v4.channel.k8s.io；应答必须是
// 101 且 Sec-WebSocket-Accept 正确（握手骗不过去就是没升级，不硬读）。
func (k *K8sJob) dialExec(ctx context.Context, ns, pod, container string, argv []string) (io.ReadWriteCloser, error) {
	q := url.Values{"container": {container}}
	for _, a := range argv {
		q.Add("command", a)
	}
	u := k.endpoint + k8sPodsPath(ns) + "/" + url.PathEscape(pod) + "/exec?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, errors.Wrap(ErrAPICall, "containerbackend: 构造 exec 请求失败: "+err.Error())
	}
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return nil, errors.Wrap(ErrAPICall, "containerbackend: 生成握手键失败: "+err.Error())
	}
	secKey := base64.StdEncoding.EncodeToString(key)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", secKey)
	req.Header.Set("Sec-WebSocket-Protocol", k8sExecSubprotocol)
	if token, terr := k8sBearerToken(k); terr != nil {
		return nil, terr
	} else if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := k.client.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// 调用方取消：请求失败**不是引擎故障**（判据已定＝取消）——按取消
			// 上抛（issue #122 的同一口径）。
			return nil, errors.Wrap(ctxErr, "containerbackend: exec 通道建立被调用方取消")
		}
		return nil, errors.Wrap(ErrAPICall, "containerbackend: apiserver exec 不可达: "+err.Error())
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		defer func() { _ = resp.Body.Close() }()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<12))
		return nil, errors.Wrap(ErrAPICall, fmt.Sprintf(
			"containerbackend: exec 未升级为 websocket（%s）——Pod 不在 Running 或通道不被支持: %s",
			resp.Status, strings.TrimSpace(string(msg))))
	}
	// Accept 键校验：base64(sha1(key+GUID))，对不上 = 握手没有被正确应答。
	if subtle.ConstantTimeCompare([]byte(resp.Header.Get("Sec-WebSocket-Accept")), []byte(wsAcceptSum(secKey))) != 1 {
		_ = resp.Body.Close()
		return nil, errors.Wrap(ErrAPICall, "containerbackend: exec 握手应答的 Sec-WebSocket-Accept 不符")
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		_ = resp.Body.Close()
		return nil, errors.Wrap(ErrAPICall, "containerbackend: exec 通道不可双向（客户端栈不支持）")
	}
	// body 所有权移交调用方（pump 读完关）——这里不再 Close。
	return rwc, nil
}

// k8sPumpExec 泵执行通道：读到终态（关闭帧 Status）或连接断开。
//
// 返回的 st 为 nil = 未收到终态（连接断开 / ctx 取消——调用方按 Cause 分流
// 预算收场或基础设施故障）。通道 3（API 错误）的载荷按 kubectl 的同款展示
// 归入 stderr（apiserver: 前缀在调用方拼）。
func k8sPumpExec(ctx context.Context, conn io.ReadWriteCloser) (*k8sExecStatus, string, string, error) {
	var (
		out, errOut strings.Builder
		st          *k8sExecStatus
		pending     []byte // 分片累积（fin=0 的数据帧，continuation 0x0 收口）
	)
	dispatch := func(buf []byte) {
		if len(buf) == 0 {
			return
		}
		switch buf[0] {
		case 1, 0: // stdout（stdin 回显理论上不会出现，按 stdout 兜）
			out.Write(buf[1:])
		case 2:
			errOut.Write(buf[1:])
		case 3:
			if errOut.Len() > 0 {
				errOut.WriteString("\n")
			}
			errOut.Write(buf[1:])
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return st, out.String(), errOut.String(), nil
		}
		fin, op, payload, err := k8sReadFrame(conn)
		if err != nil {
			if errors.Is(err, ErrFrameTooLarge) {
				// 协议违规（**不是**「连接断」）：把原因带出去，不混成
				// 「未收到终态」——否则帧长越界与普通断链在观测面同形。
				return st, out.String(), errOut.String(), err
			}
			return st, out.String(), errOut.String(), nil // 连接断 = 未收到终态，交调用方分流
		}
		switch op {
		case 0x0: // continuation：fin=1 收口整个消息
			pending = append(pending, payload...)
			if fin {
				dispatch(pending)
				pending = nil
			}
		case 0x1, 0x2: // text / binary 数据帧：首字节是通道号
			if !fin {
				pending = append(pending, payload...)
				continue
			}
			if len(pending) > 0 {
				payload = append(pending, payload...)
				pending = nil
			}
			dispatch(payload)
		case 0x8: // close：k8s 形态 = 0xFF + JSON Status
			if len(payload) > 0 && payload[0] == 0xFF {
				var s k8sExecStatus
				if jerr := json.Unmarshal(payload[1:], &s); jerr == nil && s.Status != "" {
					st = &s
				}
			}
			_ = k8sWriteFrame(conn, 0x8, payload) // 回个 close（尽力而为）
			return st, out.String(), errOut.String(), nil
		case 0x9: // ping → pong（掩码由写侧负责）
			if perr := k8sWriteFrame(conn, 0xA, payload); perr != nil {
				return st, out.String(), errOut.String(), nil
			}
		case 0xA: // pong：忽略
		}
		if st != nil {
			return st, out.String(), errOut.String(), nil
		}
	}
}

// k8sReadFrame 读一帧（服务端→客户端不掩码；带掩码的服务端按 RFC 容错解掉）。
func k8sReadFrame(conn io.Reader) (fin bool, op byte, payload []byte, err error) {
	head := make([]byte, 2)
	if _, err := io.ReadFull(conn, head); err != nil {
		return false, 0, nil, err
	}
	fin = head[0]&0x80 != 0
	op = head[0] & 0x0f
	masked := head[1]&0x80 != 0
	length := int64(head[1] & 0x7f)
	switch length {
	case 126:
		ext := make([]byte, 2)
		if _, err := io.ReadFull(conn, ext); err != nil {
			return false, 0, nil, err
		}
		length = int64(binary.BigEndian.Uint16(ext))
	case 127:
		ext := make([]byte, 8)
		if _, err := io.ReadFull(conn, ext); err != nil {
			return false, 0, nil, err
		}
		length = int64(binary.BigEndian.Uint64(ext))
	}
	// 帧长闸（issue #131 的 P0）：帧头长度是线上值，没有闸 ⇒ 一个垃圾长度
	// 就能触发巨分配。越界按协议错误断链：不分配、不截断。
	//
	// 负长度同样要拦：uint64 超 2^63 时 int64 转换会翻负，make 会 panic
	// （makeslice: len out of range）。
	if length < 0 || length > k8sMaxFrameSize {
		return false, 0, nil, errors.Wrap(ErrFrameTooLarge, fmt.Sprintf(
			"containerbackend: k8s exec 帧长 %d 字节越界（上限 %d 字节）——按协议错误断链",
			length, k8sMaxFrameSize))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(conn, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}

// k8sWriteFrame 写一帧（客户端→服务端必须掩码，RFC 6455 强制）。
func k8sWriteFrame(conn io.WriteCloser, op byte, payload []byte) error {
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	head := []byte{0x80 | op} // fin=1
	n := len(payload)
	switch {
	case n < 126:
		head = append(head, byte(0x80|n))
	case n < 1<<16:
		head = append(head, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(head[2:], uint16(n))
	default:
		head = append(head, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		head = append(head, ext[:]...)
	}
	head = append(head, mask[:]...)
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	if _, err := conn.Write(append(head, masked...)); err != nil {
		return err
	}
	return nil
}

// wsAcceptSum RFC 6455 握手应答键：base64(sha1(key+GUID))。
func wsAcceptSum(secKey string) string {
	h := sha1.Sum([]byte(secKey + wsGUID))
	return base64.StdEncoding.EncodeToString(h[:])
}

// parseExitCode 从 NonZeroExitCode 的 message 里解析退出码（apiserver 的
// 线上形态："command terminated with exit code N"；kubectl 同样解析它）。
func parseExitCode(message string) (int, bool) {
	const marker = "exit code "
	i := strings.LastIndex(message, marker)
	if i < 0 {
		return 0, false
	}
	rest := message[i+len(marker):]
	if j := strings.IndexFunc(rest, func(r rune) bool { return r < '0' || r > '9' }); j >= 0 {
		rest = rest[:j]
	}
	n, err := strconv.Atoi(rest)
	if err != nil {
		return 0, false
	}
	return n, true
}
