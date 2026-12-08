// dockersessionfake_test.go —— 假 Docker 引擎的会话驻留面扩展：容器名册、
// exec 实例与 hijack 流（fixture 独立成文件，与 k8sjobfake_test.go 同一
// 放置纪律）。一步式的假引擎（fakeEngine）不动——两套路由不共享，防止
// 会话面改坏一步式的判据面。

package containerbackend

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

// fakeDockerContainer 引擎名册里的一只容器（id 与 name 双键指向同一实例）。
type fakeDockerContainer struct {
	id      string
	name    string
	running bool
	labels  map[string]string
}

// fakeDockerHost 会话面的假引擎：容器名册按事实维护（create 建、start 置
// 活、remove 删），exec 实例记录请求体、按脚本回 hijack 流。
type fakeDockerHost struct {
	mu sync.Mutex

	containers   map[string]*fakeDockerContainer
	createBodies []createBody
	createNames  []string
	started      []string
	execCreates  []dockerExecCreateBody
	removed      []string

	createStatus   int // 0 = 正常
	startStatus    int // 0 = 正常
	deleteAttempts int // DELETE 全量计数（含 404）

	// exec 流脚本：frames 为多路复用帧（frame() 构造）；hang = 挂住不给
	// EOF（墙钟/取消收场用例——客户端关流才返回）；exitCode/running 是 exec
	// inspect 的应答面。
	frames   [][]byte
	hang     bool
	exitCode int
	running  bool
	// execStreams hijack 流已建立的次数（调用确实进到读侧的信号——
	// 取消用例据此在**读侧阻塞中**取消，不靠 sleep 猜时机）。
	execStreams int
}

func (f *fakeDockerHost) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1.41/containers/create", func(w http.ResponseWriter, r *http.Request) {
		var body createBody
		_ = json.NewDecoder(r.Body).Decode(&body)
		name := r.URL.Query().Get("name")
		f.mu.Lock()
		st := f.createStatus
		f.createBodies = append(f.createBodies, body)
		f.createNames = append(f.createNames, name)
		f.mu.Unlock()
		if st != 0 {
			writeDockerStatus(w, st, "rejected")
			return
		}
		id := "sess-" + strconv.Itoa(len(f.snapshot().createBodies))
		c := &fakeDockerContainer{id: id, name: name, labels: body.Labels}
		f.mu.Lock()
		if f.containers == nil {
			f.containers = map[string]*fakeDockerContainer{}
		}
		f.containers[id], f.containers[name] = c, c
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"Id":"` + id + `"}`))
	})
	mux.HandleFunc("POST /v1.41/containers/{id}/start", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if st := f.startStatus; st != 0 {
			writeDockerStatus(w, st, "start rejected")
			return
		}
		c, ok := f.containers[r.PathValue("id")]
		if !ok {
			writeDockerStatus(w, http.StatusNotFound, "no such container")
			return
		}
		c.running = true
		f.started = append(f.started, c.id)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1.41/containers/{id}/json", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		c, ok := f.containers[r.PathValue("id")]
		f.mu.Unlock()
		if !ok {
			writeDockerStatus(w, http.StatusNotFound, "no such container")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"State":  map[string]any{"Running": c.running},
			"Config": map[string]any{"Labels": c.labels},
		})
	})
	mux.HandleFunc("DELETE /v1.41/containers/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.deleteAttempts++ // 全量计数（含 404）：reaper 解除判据要数到未命中的删除
		c, ok := f.containers[r.PathValue("id")]
		if ok {
			delete(f.containers, c.id)
			delete(f.containers, c.name)
			f.removed = append(f.removed, c.id)
		}
		f.mu.Unlock()
		if !ok {
			writeDockerStatus(w, http.StatusNotFound, "no such container")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1.41/containers/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		var body dockerExecCreateBody
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.execCreates = append(f.execCreates, body)
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"Id":"exec-1"}`))
	})
	mux.HandleFunc("POST /v1.41/exec/{id}/start", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		frames, hang := f.frames, f.hang
		f.mu.Unlock()
		hj, ok := w.(http.Hijacker)
		if !ok {
			writeDockerStatus(w, http.StatusInternalServerError, "no hijack")
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = brw.WriteString("HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.raw-stream\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
		_ = brw.Flush()
		// 流已应答（客户端的 101 应答已在路上）——计数放在应答**之后**：
		// 取消用例据此知道「应答已发出」，再给客户端一点收口时间。
		f.mu.Lock()
		f.execStreams++
		f.mu.Unlock()
		for _, fr := range frames {
			if _, err := conn.Write(fr); err != nil {
				return
			}
		}
		if hang {
			// 挂住不给 EOF：客户端（墙钟收场）关流即返回。
			_, _ = io.Copy(io.Discard, conn)
		}
	})
	mux.HandleFunc("GET /v1.41/exec/{id}/json", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		code, running := f.exitCode, f.running
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"ExitCode":` + strconv.Itoa(code) + `,"Running":` + boolStr(running) + `}`))
	})
	return mux
}

// seedContainer 在名册里预置一只容器（对账用例）。
func (f *fakeDockerHost) seedContainer(name string, running bool, labels map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.containers == nil {
		f.containers = map[string]*fakeDockerContainer{}
	}
	c := &fakeDockerContainer{id: "seeded-" + name, name: name, running: running, labels: labels}
	f.containers[c.id], f.containers[c.name] = c, c
}

// snapshot 名册与调用计数的锁内快照（断言面用）。
type fakeDockerSnapshot struct {
	createBodies   []createBody
	createNames    []string
	started        []string
	execCreates    []dockerExecCreateBody
	removed        []string
	deleteAttempts int
	execStreams    int // hijack 流已建立次数
	live           []string // 活容器名
}

func (f *fakeDockerHost) snapshot() fakeDockerSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := fakeDockerSnapshot{
		createBodies:   append([]createBody(nil), f.createBodies...),
		createNames:    append([]string(nil), f.createNames...),
		started:        append([]string(nil), f.started...),
		execCreates:    append([]dockerExecCreateBody(nil), f.execCreates...),
		removed:        append([]string(nil), f.removed...),
		deleteAttempts: f.deleteAttempts,
		execStreams:    f.execStreams,
	}
	for key, c := range f.containers {
		if c.id == key { // 双键去重：只数 id 键
			s.live = append(s.live, c.name)
		}
	}
	return s
}

func writeDockerStatus(w http.ResponseWriter, code int, msg string) {
	w.WriteHeader(code)
	_, _ = w.Write([]byte(`{"message":"` + msg + `"}`))
}

// newFakeDockerSession 起假引擎并构造后端（挂载白名单与既有 newFake 同款）。
func newFakeDockerSession(t *testing.T, f *fakeDockerHost, opts ...DockerOption) *Docker {
	t.Helper()
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	opts = append([]DockerOption{
		WithEndpoint(srv.URL),
		WithMountPolicy(MountPolicy{AllowedSources: []string{"/src"}}),
	}, opts...)
	return NewDocker(opts...)
}

// waitRemoved 轮询等 reaper 兜底收场（TTL 用例——定时器到点异步删）。
func waitRemoved(t *testing.T, f *fakeDockerHost, id string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := f.snapshot()
		for _, r := range snap.removed {
			if r == id {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("TTL reaper 未在期限内收场容器 %s（removed=%v）", id, f.snapshot().removed)
}
