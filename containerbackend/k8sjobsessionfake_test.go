// k8sjobsessionfake_test.go —— 假 kube-apiserver 的会话驻留面扩展（issue #66）：
// v1 Pod 名册（POST/GET/DELETE，UID 前置条件）与 exec 子资源的 websocket
// 服务端（hijack + 101 升级 + v4 通道帧）。fixture 独立成文件，与
// k8sjobfake_test.go 同一放置纪律；字段定义在 fakeKube（彼文件）。

package containerbackend

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// sessionRoutes 给假 apiserver 挂会话驻留面的路由（Pod 名册 + exec websocket）。
func (f *fakeKube) sessionRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/namespaces/{ns}/pods", func(w http.ResponseWriter, r *http.Request) {
		raw := readBody(r)
		var pod k8sPodObject
		_ = json.Unmarshal(raw, &pod)
		f.mu.Lock()
		if f.sessionPods == nil {
			f.sessionPods = map[string]*fakeSessionPod{}
		}
		phase := f.sessPodPhase
		if phase == "" {
			phase = "Running"
		}
		uid := "uid-sess-" + strconv.Itoa(len(f.sessPodRaw)+1)
		f.sessPodRaw = append(f.sessPodRaw, raw)
		st := f.podCreateStatus
		labels := pod.Metadata.Labels
		if st == http.StatusConflict && f.podConflictLabels != nil {
			// 409 = 同名 Pod 已存在：它是谁的由 podConflictLabels 决定
			//（issue #132：同名但不是本 executions 家族对象）。
			labels = f.podConflictLabels
		}
		f.sessionPods[pod.Metadata.Name] = &fakeSessionPod{uid: uid, labels: labels, phase: phase}
		f.mu.Unlock()
		if st != 0 {
			writeStatus(w, st, "pods rejected")
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"metadata": map[string]any{"name": pod.Metadata.Name, "uid": uid}})
	})
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/pods/{pod}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.sessPodGets++
		p, ok := f.sessionPods[r.PathValue("pod")]
		f.mu.Unlock()
		if !ok {
			writeStatus(w, http.StatusNotFound, "pods not found")
			return
		}
		meta := map[string]any{"name": r.PathValue("pod"), "uid": p.uid, "labels": p.labels}
		if p.deleting {
			meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"apiVersion": "v1", "kind": "Pod", "metadata": meta,
			"status": map[string]any{"phase": p.phase},
		})
	})
	mux.HandleFunc("DELETE /api/v1/namespaces/{ns}/pods/{pod}", func(w http.ResponseWriter, r *http.Request) {
		raw := readBody(r)
		f.mu.Lock()
		f.sessPodDeletes = append(f.sessPodDeletes, fakePodDelete{name: r.PathValue("pod"), body: raw})
		var opts k8sDeleteOptions
		_ = json.Unmarshal(raw, &opts)
		p, ok := f.sessionPods[r.PathValue("pod")]
		if ok && opts.Preconditions != nil && opts.Preconditions.UID != "" && opts.Preconditions.UID != p.uid {
			f.mu.Unlock()
			// 真 apiserver 的 preconditions.uid 不成立时回 409，且不删对象。
			writeStatus(w, http.StatusConflict, "Precondition failed: uid mismatch")
			return
		}
		delete(f.sessionPods, r.PathValue("pod"))
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"status": "Success"})
	})
	mux.HandleFunc("GET /api/v1/namespaces/{ns}/pods/{pod}/exec", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		p, ok := f.sessionPods[r.PathValue("pod")]
		live := ok && p.phase == "Running" && !p.deleting
		queries := r.URL.Query()
		f.sessExecQuery = append(f.sessExecQuery, queries)
		frames, status, hang := f.sessExecFrames, f.sessExecStatus, f.sessExecHang
		f.mu.Unlock()
		if !live {
			// TTL 到点 / Pod 消失后的调用：apiserver 对非 Running 的 Pod 拒绝 exec。
			writeStatus(w, http.StatusNotFound, "pods not found or not running")
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			writeStatus(w, http.StatusInternalServerError, "no hijack")
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		// websocket 升级应答（Accept 键按 RFC 6455 计算——客户端校验它；
		// Sec-WebSocket-Key 是握手头，不是查询参数）。
		keySum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + wsGUID))
		acc := base64.StdEncoding.EncodeToString(keySum[:])
		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + acc + "\r\nSec-WebSocket-Protocol: " + k8sExecSubprotocol + "\r\n\r\n")
		_ = brw.Flush()
		f.mu.Lock()
		f.sessExecUpg++
		f.mu.Unlock()
		for _, fr := range frames {
			if _, err := conn.Write(wsSrvFrame(0x2, fr)); err != nil {
				return
			}
		}
		if status != nil {
			payload, _ := json.Marshal(status)
			_, _ = conn.Write(wsSrvFrame(0x8, append([]byte{0xFF}, payload...)))
		}
		if hang {
			// 挂住不给终态：客户端（墙钟收场）关连接即返回。
			_, _ = io.Copy(io.Discard, conn)
		}
		// 读客户端的回帧（close/pong，掩码形态）再关——不读会有 RST 竞态。
		_, _, _, _ = wsSrvReadFrame(brw)
	})
}

// seedSessionPod 名册里预置一只会话 Pod（对账用例）。
func (f *fakeKube) seedSessionPod(name string, labels map[string]string, phase string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sessionPods == nil {
		f.sessionPods = map[string]*fakeSessionPod{}
	}
	f.sessionPods[name] = &fakeSessionPod{uid: "uid-live-" + name, labels: labels, phase: phase}
}

// sessSnapshot 会话面调用计数的锁内快照。
type sessSnapshot struct {
	podRaw     [][]byte
	podDeletes []fakePodDelete
	podGets    int
	execQuery  []url.Values
	execUpg    int
	live       int
}

func (f *fakeKube) sessSnapshot() sessSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return sessSnapshot{
		podRaw:     append([][]byte(nil), f.sessPodRaw...),
		podDeletes: append([]fakePodDelete(nil), f.sessPodDeletes...),
		podGets:    f.sessPodGets,
		execQuery:  append([]url.Values(nil), f.sessExecQuery...),
		execUpg:    f.sessExecUpg,
		live:       len(f.sessionPods),
	}
}

// waitSessionGone 轮询等 Pod 名册清空（TTL 到点 / Destroy 的异步面）。
func waitSessionGone(t *testing.T, f *fakeKube) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n := f.sessSnapshot().live; n == 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("会话 Pod 未在期限内收场（live=%d）", f.sessSnapshot().live)
}

// ── 假服务端的 websocket 帧工具（服务端→客户端不掩码；客户端→服务端带掩码）──

// wsSrvFrame 构造一帧服务端数据/关闭帧。
func wsSrvFrame(op byte, payload []byte) []byte {
	out := []byte{0x80 | op, byte(len(payload))}
	return append(out, payload...)
}

// chFrame 构造一个 v4 通道的数据载荷（首字节 = 通道号）。
func chFrame(channel byte, data string) []byte {
	return append([]byte{channel}, data...)
}

// wsSrvReadFrame 读一帧客户端帧（掩码形态，解掉掩码取负载）。
func wsSrvReadFrame(brw interface{ Read([]byte) (int, error) }) (op byte, payload []byte, fin bool, err error) {
	head := make([]byte, 2)
	if _, err := io.ReadFull(brw, head); err != nil {
		return 0, nil, false, err
	}
	fin = head[0]&0x80 != 0
	op = head[0] & 0x0f
	masked := head[1]&0x80 != 0
	length := int(head[1] & 0x7f)
	if length == 126 {
		ext := make([]byte, 2)
		if _, err := io.ReadFull(brw, ext); err != nil {
			return 0, nil, false, err
		}
		length = int(binary.BigEndian.Uint16(ext))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(brw, mask[:]); err != nil {
			return 0, nil, false, err
		}
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(brw, payload); err != nil {
		return 0, nil, false, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, fin, nil
}

// newFakeK8sSession 会话面用例的后端构造（与 newFakeK8sJob 同款装配：
// 禁网档全链缺省，轮询间隔压到测试节奏）。
func newFakeK8sSession(t *testing.T, f *fakeKube, extra ...K8sJobOption) *K8sJob {
	t.Helper()
	return newFakeK8sJob(t, f, extra...)
}

// runSessionCreate 造一个最简会话声明（挂载落在白名单内）。
func runSessionCreate(executionID string) SessionSpec {
	return SessionSpec{
		Image:       testK8sImage,
		Env:         []string{"A=1"},
		Mounts:      []backend.Mount{{Source: "/src/data", Target: "/data", ReadOnly: true}},
		WorkDir:     "/w",
		Budget:      sandbox.Budget{MaxMemory: 1 << 20},
		ExecutionID: executionID,
	}
}
