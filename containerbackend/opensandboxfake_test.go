// opensandboxfake_test.go —— 假 OpenSandbox 服务（lifecycle + execd 同一进程
// 两面）：记录请求、按脚本应答。判据用例在 opensandbox_test.go，与判据同放置
// 纪律见 mountpolicy_test.go（夹具独立成文件同 k8sjobfake_test.go 惯例）。

package containerbackend

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeOSB 假 OpenSandbox：lifecycle + execd 同一进程两面，记录请求、按脚本应答。
type fakeOSB struct {
	mu sync.Mutex

	createBodies []osbCreateBody
	deleted      []string
	commandArgvs [][]string
	commandEnvs  []map[string]string
	apiKeys      []string

	createStatus  int             // 0 = 正常 202
	listStatus    int             // 0 = 正常 200
	listItems     []osbSandboxRef // 对账列表应答
	policyDefault string          // networkpolicy 读回的 defaultAction（空 = "deny"）
	policyRules   []osbNetworkRule
	sseByArgv0    map[string]string // 按 argv[0] 应答 SSE 流
	sseDefault    string            // 其余命令的 SSE 流
	hangCommand   bool              // 命令流挂起（墙钟用例）
}

func (f *fakeOSB) handler(execdBase string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		var body osbCreateBody
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.createBodies = append(f.createBodies, body)
		f.apiKeys = append(f.apiKeys, r.Header.Get("OPEN-SANDBOX-API-KEY"))
		st := f.createStatus
		f.mu.Unlock()
		if st != 0 {
			w.WriteHeader(st)
			_, _ = w.Write([]byte(`{"code":"rejected","message":"no"}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"sb-1","status":{"state":"Running"}}`))
	})
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		st, items := f.listStatus, f.listItems
		f.mu.Unlock()
		if st != 0 {
			w.WriteHeader(st)
			_, _ = w.Write([]byte(`{"code":"boom","message":"list failed"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(osbListResponse{Items: items})
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.deleted = append(f.deleted, r.PathValue("id"))
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/endpoints/{port}", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"endpoint":"` + execdBase + `","headers":{"X-EXECD-ACCESS-TOKEN":"tok"}}`))
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/networkpolicy", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		def, rules := f.policyDefault, f.policyRules
		f.mu.Unlock()
		if def == "" {
			def = "deny"
		}
		_ = json.NewEncoder(w).Encode(osbPolicyStatus{Policy: osbNetworkPolicy{DefaultAction: def, Egress: rules}})
	})
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /command", func(w http.ResponseWriter, r *http.Request) {
		var body osbCommandBody
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.commandArgvs = append(f.commandArgvs, body.Argv)
		f.commandEnvs = append(f.commandEnvs, body.Env)
		sse := f.sseDefault
		if len(body.Argv) > 0 && f.sseByArgv0 != nil {
			if s, ok := f.sseByArgv0[body.Argv[0]]; ok {
				sse = s
			}
		}
		hang := f.hangCommand
		f.mu.Unlock()
		if hang {
			<-r.Context().Done() // 墙钟用例：挂住不给终态
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sse))
	})
	return mux
}

// newFakeOSB 起假服务并构造后端（禁网/探测按用例自行装配）。
// lifecycle 与 execd 同一进程两面：端点应答把 execd 基址指回自身。
func newFakeOSB(t *testing.T, f *fakeOSB, opts ...OpenSandboxOption) (*OpenSandbox, *fakeOSB) {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.handler(srv.URL).ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	o := NewOpenSandbox(append([]OpenSandboxOption{
		WithOpenSandboxEndpoint(srv.URL),
		WithOpenSandboxReadyWait(2 * time.Second),
	}, opts...)...)
	return o, f
}

// snapshotCreates 创建请求的锁内快照（会话驻留面用例，opensandboxsession_test.go）。
func (f *fakeOSB) snapshotCreates() []osbCreateBody {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]osbCreateBody(nil), f.createBodies...)
}

// snapshotDeletes 销毁记录的锁内快照（会话驻留面用例）。
func (f *fakeOSB) snapshotDeletes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deleted...)
}

// sseOK 成功收流（NDJSON——execd 的实际帧形态：裸 JSON + 空行分隔；
// Content-Type 是 text/event-stream 但字节面不是 data: 帧）。
func sseOK(stdout, stderr string) string {
	var b strings.Builder
	b.WriteString(`{"type":"init","text":"cmd-1"}` + "\n\n")
	if stdout != "" {
		b.WriteString(`{"type":"stdout","text":` + mustJSON(stdout) + "}" + "\n\n")
	}
	if stderr != "" {
		b.WriteString(`{"type":"stderr","text":` + mustJSON(stderr) + "}" + "\n\n")
	}
	b.WriteString(`{"type":"execution_complete","exit_code":0}` + "\n\n")
	return b.String()
}

// sseFail 失败终态（error 事件）。exitCode < 0 = 不带 exit_code（服务端未回报）。
func sseFail(exitCode int, ename, evalue string) string {
	code := ""
	if exitCode >= 0 {
		code = ",\"exit_code\":" + strconv.Itoa(exitCode)
	}
	return `{"type":"init","text":"cmd-1"}` + "\n\n" +
		`{"type":"error","error":{"ename":` + mustJSON(ename) +
		`,"evalue":` + mustJSON(evalue) + code + "}}" + "\n\n"
}

func mustJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
