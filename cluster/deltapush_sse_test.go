// deltapush_sse_test.go —— 增量推送参考传输的 SSE 判据（runtime#215/#222）。
//
// 本文件是**不依赖 PG** 的判据面：数据面用合成替身（fakeDeltaSource），
// 钉住三件事——
//
//   - 非法游标 fail-closed（400），不静默按 0 全量回放；
//   - 回放与推流在同一 id 序上，且心跳注释帧在场（防中间层掐空闲长连接）；
//   - 消费方重连：退避增长 + 连续失败达上限即放弃并返回最后一次错误
//     （async.Supervise 语义；旧注释承诺的「多次失败后返回」此前是假的）。
//
// 真 PG 形态的「不丢不重」判据在 cluster/pg_deltapush_test.go（需 DSN）。

package cluster

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// fakeDeltaSource 增量数据面的测试替身：按游标返回合成事件（游标只进不退）。
type fakeDeltaSource struct {
	mu     sync.Mutex
	events []eventbus.Event
	reads  int
}

// Read 实现 deltaSource。
func (f *fakeDeltaSource) Read(_ context.Context, cursor uint64, limit int) ([]eventbus.Event, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	out := make([]eventbus.Event, 0, limit)
	next := cursor
	for _, ev := range f.events {
		if ev.ID <= cursor {
			continue
		}
		out = append(out, ev)
		if ev.ID > next {
			next = ev.ID
		}
		if len(out) >= limit {
			break
		}
	}
	return out, next, nil
}

// readsOf 已读次数（观测面：判据要知道推流确实在轮询）。
func (f *fakeDeltaSource) readsOf() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads
}

// deltaTestEvent 合成一条增量事件。
func deltaTestEvent(id uint64, session, text string) eventbus.Event {
	return eventbus.Event{
		ID:         id,
		SessionID:  session,
		Type:       "agent.content_delta",
		Level:      "info",
		Payload:    map[string]any{"text": text},
		OccurredAt: time.Unix(0, int64(id)).UTC(),
	}
}

// TestDeltaCursorParse 游标判定：query 优先、头回退、非法一律判红
// （非法游标 ⇒ 400 fail-closed；静默按 0 全量回放 = 一次昂贵的误回放）。
func TestDeltaCursorParse(t *testing.T) {
	cases := []struct {
		name   string
		query  string
		header string
		want   uint64
		wantOK bool
	}{
		{name: "无游标=从头回放", want: 0, wantOK: true},
		{name: "合法十进制", query: "42", want: 42, wantOK: true},
		{name: "两侧空白容忍", query: " 42 ", want: 42, wantOK: true},
		{name: "负数非法", query: "-1", wantOK: false},
		{name: "正号非法", query: "+1", wantOK: false},
		{name: "小数非法", query: "1.5", wantOK: false},
		{name: "非数字非法", query: "abc", wantOK: false},
		{name: "十六进制非法", query: "0x10", wantOK: false},
		{name: "溢出非法", query: "18446744073709551616", wantOK: false},
		{name: "头回退", header: "7", want: 7, wantOK: true},
		{name: "query 优先于头", query: "42", header: "7", want: 42, wantOK: true},
		{name: "头非法判红", header: "abc", wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/delta", nil)
			q := url.Values{"session": []string{"s1"}}
			if tc.query != "" {
				q.Set("cursor", tc.query)
			}
			r.URL.RawQuery = q.Encode()
			if tc.header != "" {
				r.Header.Set("Last-Event-ID", tc.header)
			}
			got, ok := deltaCursor(r)
			if ok != tc.wantOK {
				t.Fatalf("ok 不对: got=%v want=%v", ok, tc.wantOK)
			}
			if ok && got != tc.want {
				t.Fatalf("游标不对: got=%d want=%d", got, tc.want)
			}
		})
	}
}

// TestDeltaStreamServerRejectsInvalidCursor 非法游标 ⇒ 400（fail-closed）。
//
// 反向验证：把判定放宽成「非法按 0」，本用例即红（返回 200 + 全量回放）。
func TestDeltaStreamServerRejectsInvalidCursor(t *testing.T) {
	src := &fakeDeltaSource{events: []eventbus.Event{deltaTestEvent(1, "s1", "a")}}
	srv := &DeltaStreamServer{src: src, Poll: 10 * time.Millisecond}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/delta?session=s1&cursor=abc", nil))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("非法游标应 400: got=%d body=%q", w.Code, w.Body.String())
	}
	if src.readsOf() != 0 {
		t.Fatalf("非法游标不得触发读面（不该有回放放大）: reads=%d", src.readsOf())
	}
}

// TestDeltaStreamServerStreamsBacklogWithHeartbeat 回放 + 心跳帧：
//
//   - 本 session 的增量片段按 id 升序出场（data 帧 JSON 形状沿用既有口径）；
//   - 别的 session 的片段不出场；
//   - 心跳注释帧在场（idle 长连接的保活面）。
func TestDeltaStreamServerStreamsBacklogWithHeartbeat(t *testing.T) {
	src := &fakeDeltaSource{events: []eventbus.Event{
		deltaTestEvent(1, "s1", "a"),
		deltaTestEvent(2, "other", "x"),
		deltaTestEvent(3, "s1", "b"),
	}}
	srv := &DeltaStreamServer{src: src, Poll: 10 * time.Millisecond, Heartbeat: 20 * time.Millisecond}
	hs := httptest.NewServer(srv)
	defer hs.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, hs.URL+"?session=s1", nil)
	if err != nil {
		t.Fatalf("构造请求: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("连接 SSE 端点: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE 端点应 200: got=%d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type 应为 text/event-stream: got=%q", ct)
	}

	var lines []string
	sc := bufio.NewScanner(resp.Body)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if !sc.Scan() {
			break
		}
		lines = append(lines, sc.Text())
		if deltaHasHeartbeat(lines) && len(deltaDataLines(lines)) >= 2 {
			break
		}
	}

	data := deltaDataLines(lines)
	if len(data) != 2 {
		t.Fatalf("应恰好两片本 session 的增量: got=%v lines=%v", data, lines)
	}
	if !strings.Contains(data[0], "\"id\":1") || !strings.Contains(data[0], "\"text\":\"a\"") {
		t.Fatalf("第一片 JSON 形状不对: %q", data[0])
	}
	if !strings.Contains(data[1], "\"id\":3") || !strings.Contains(data[1], "\"text\":\"b\"") {
		t.Fatalf("第二片 JSON 形状不对: %q", data[1])
	}
	for _, d := range data {
		if strings.Contains(d, "\"text\":\"x\"") {
			t.Fatalf("别的 session 的片段不该出场: %q", d)
		}
	}
	if !deltaHasHeartbeat(lines) {
		t.Fatalf("心跳注释帧缺失（idle 长连接会被中间层掐断）: lines=%v", lines)
	}
	if src.readsOf() == 0 {
		t.Fatal("推流/回放应真的读过数据面（判据没被执行）")
	}
}

// deltaDataLines 取出 data 帧行（按出现次序）。
func deltaDataLines(lines []string) []string {
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		if strings.HasPrefix(l, "data: ") {
			out = append(out, strings.TrimPrefix(l, "data: "))
		}
	}
	return out
}

// deltaHasHeartbeat 心跳注释帧在场？（冒号开头的注释行）。
func deltaHasHeartbeat(lines []string) bool {
	for _, l := range lines {
		if strings.HasPrefix(l, ":") {
			return true
		}
	}
	return false
}

// TestDeltaStreamClientGiveUpAfterMaxFailures 连续重连失败达上限 ⇒ 放弃
// 重连并返回最后一次错误；OnError 每次失败可见一次（不多不少）。
//
// 这钉的是旧注释承诺过、但实现里并不存在的语义（「多次失败后返回最后一次
// 错误」——旧实现只有 ctx 取消出口，没有失败上限）。
func TestDeltaStreamClientGiveUpAfterMaxFailures(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer hs.Close()

	client, err := NewDeltaStreamClient(hs.URL, "s1", 0,
		func(context.Context, uint64) error { return nil },
		func(context.Context, string, map[string]any) error { return nil })
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}
	client.MaxConsecutiveFailures = 2
	var mu sync.Mutex
	var seen []error
	client.OnError = func(e error) {
		mu.Lock()
		seen = append(seen, e)
		mu.Unlock()
	}

	runErr := client.Run(context.Background())
	if runErr == nil {
		t.Fatal("连续失败达上限应返回最后一次错误（不得静默返回 nil）")
	}
	mu.Lock()
	n := len(seen)
	mu.Unlock()
	if n != 2 {
		t.Fatalf("OnError 应每次失败各一次: got=%d want=2", n)
	}
}

// TestDeltaStreamClientBackoffGrows 重连退避是**指数**的（固定 1s 退避在
// 控制面抖动时退化成同步重连风暴）：第 k 次失败后的等待 1s→2s→4s。
func TestDeltaStreamClientBackoffGrows(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer hs.Close()

	client, err := NewDeltaStreamClient(hs.URL, "s1", 0,
		func(context.Context, uint64) error { return nil },
		func(context.Context, string, map[string]any) error { return nil })
	if err != nil {
		t.Fatalf("装配消费方: %v", err)
	}
	client.MaxConsecutiveFailures = 3
	var mu sync.Mutex
	var at []time.Time
	client.OnError = func(error) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
	}

	start := time.Now()
	runErr := client.Run(context.Background())
	elapsed := time.Since(start)
	if runErr == nil {
		t.Fatal("连续失败达上限应返回最后一次错误")
	}
	mu.Lock()
	stamps := append([]time.Time(nil), at...)
	mu.Unlock()
	if len(stamps) != 3 {
		t.Fatalf("应记录三次失败: got=%d", len(stamps))
	}
	gap1 := stamps[1].Sub(stamps[0])
	gap2 := stamps[2].Sub(stamps[1])
	if gap1 < 900*time.Millisecond {
		t.Fatalf("第一次退避应≈1s: got=%s", gap1)
	}
	if gap2 <= gap1 {
		t.Fatalf("退避应指数增长（第二次应大于第一次）: gap1=%s gap2=%s", gap1, gap2)
	}
	if gap2 < 1800*time.Millisecond {
		t.Fatalf("第二次退避应≈2s: got=%s", gap2)
	}
	if elapsed < 3*time.Second {
		t.Fatalf("总耗时应覆盖 1s+2s 两次退避: got=%s", elapsed)
	}
}
