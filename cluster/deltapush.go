// deltapush.go —— 跨网段增量推送的**参考传输**：SSE 长连接视图 +
// 断线降级游标补读（runtime#178）。
//
// # 它补的是哪一段（以及它刻意不补的）
//
// DeltaSink 的跨网段传输与 DeltaBridge 的长连接面此前都显式留白
// （cluster/machine.go / deltabridge.go：跨网段传输归宿主）。宿主各写一套
// 推送必然各判一套——「从哪个游标起补、补读与实时流怎么衔接、重复投递
// 怎么去重」是**判定语义**，该有一份参考。本文件给最小参考：
//
//   - @@DeltaStreamServer@@（控制面侧）：SSE 端点，**同一个 PG 事件面**的
//     长连接视图——从客户端给的游标起先补后推（顺序有界：补读按事件 id
//     升序，推流续在同一序上）；数据面仍是共享 PG（长连接不可用时它还在）。
//   - @@DeltaStreamClient@@（消费方侧）：连接 SSE，按（sessionID, 事件 id）
//     **幂等去重**（at-least-once 投递的前提），游标经回调持久化（宿主可
//     用 pgstore.TailCursorStore 形态）；断线自动降级为 DeltaBridge 游标
//     轮询补读——降级路径与长连接读**同一个源**，衔接顺序仍按 id 序。
//
// # 判据成文（游标纪律，宿主自建传输时对照）
//
//   - **补读起点 = 消费方已确认游标**（不是服务端游标：消费方可能落后）；
//   - **重复投递以（sessionID, 事件 id）幂等去重**——推送是 at-least-once：
//     重连后重推游标后的片段是正确行为，去重是消费方义务；
//   - **游标推进只进不退**，推进到本批全部事件的最大 id（含非增量事件
//     ——与 DeltaBridge.Read 同一口径，避免同一批被反复扫描）；
//   - **事件不丢不重**的可判口径 = 消费方按 id 升序收到、集合无重复。
//
// # 判据归上游（oekit/pkg/sse / oekit/concurrency/async）
//
//   - SSE 应答（响应头四件套、写帧、心跳帧、订阅/回放去重）与游标判定
//     归 oekit/pkg/sse：手写应答器的那份「游标非法静默归零」= 一次昂贵
//     的误回放，且没有心跳帧 ⇒ 中间层掐空闲长连接；
//   - 消费方重连的退避/失败上限归 oekit/concurrency/async.Supervise：
//     固定 1s 退避在控制面抖动时退化成同步重连风暴。
//
// # 边界
//
//   - 单向（执行机 → 控制面）：控制指令走控制面安全点消费通道，本面不碰；
//   - 不引入消息中间件（PG 事件面是唯一数据源；长连接是它的视图）；
//   - 拉取式派发（认领/租约）始终是主路径——长连接不可用时降级补读，
//     派发面零变化。
package cluster

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/sse"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// deltaSource 增量数据面：按游标读事件窗口（回放与推流**同源同口径**）。
type deltaSource interface {
	Read(ctx context.Context, cursor uint64, limit int) ([]eventbus.Event, uint64, error)
}

// deltaStreamBatch 单批事件数（回放与推流共用）。
const deltaStreamBatch = 200

// DeltaStreamServer SSE 端点：共享 PG 事件面的长连接视图。
//
// 请求形态：GET /delta?session=<id>&cursor=<n>。响应：SSE 流，每条增量
// 片段一个 `data:` 事件（JSON：id + 原载荷），游标随流推进；连接由消费方
// 关闭（本服务端不超时断开——补读大回放是合法场景）。
//
// **判据归 oekit/pkg/sse**（单一上游）：游标判定（sse.ParseCursor，非法
// 400 fail-closed）、响应头四件套与写帧/心跳/去重（sse.Responder）全部由
// 上游应答器承接——本仓不另写第二份 SSE 应答器。
type DeltaStreamServer struct {
	// src 增量数据面（同一个 PG 事件面；构造子注入 bridge）。
	src deltaSource
	// Poll 追平后的推流间隔（<=0 = 200ms）。数据源是 PG——推流本质是
	// 有界轮询的推送视图，间隔按宿主吞吐定。
	Poll time.Duration
	// Heartbeat 心跳注释帧间隔（<=0 = sse.DefaultHeartbeat 15s）。
	// 心跳帧填满字节流，防反代/负载均衡掐空闲长连接（取值理由见上游包文档）。
	Heartbeat time.Duration
}

// NewDeltaStreamServer 装配推送端点（bridge 必填——读同一个源，不建第二
// 条读路径）。
func NewDeltaStreamServer(bridge *DeltaBridge) (*DeltaStreamServer, error) {
	if bridge == nil {
		return nil, errors.New("cluster: 增量推送端点缺桥接（nil bridge = 没有数据源）")
	}
	return &DeltaStreamServer{src: bridge}, nil
}

// ServeHTTP 实现 SSE 端点（补读 + 推流在同一 id 序上）。
func (s *DeltaStreamServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	cursor, ok := deltaCursor(r)
	if !ok {
		// 非法游标 fail-closed：静默按 0 全量回放会放大成一次昂贵的误回放。
		http.Error(w, "cursor must be an unsigned integer", http.StatusBadRequest)
		return
	}
	// 应答器按 SSE 标准头读游标 ⇒ 把判定后的游标写回头（游标口径单源，
	// 本端点不另立一套「头 vs query」的读法）。
	r.Header.Set("Last-Event-ID", strconv.FormatUint(cursor, 10))

	hub := sse.NewHub()
	// 实时面：轮询数据源喂 Hub（应答器只管写帧、去重与心跳）。
	async.GoSafeWithContextLabeled(r.Context(), "cluster.delta_stream_poll", func(ctx context.Context) {
		s.pollDelta(ctx, hub, session, cursor)
	})
	responder := sse.NewResponderCtx(hub,
		func(ctx context.Context, after uint64) []sse.Event {
			return s.replayDelta(ctx, session, after)
		},
		sse.WithHeartbeat(s.heartbeat()))
	responder.ServeHTTP(w, r)
}

// deltaCursor 解析请求游标：query 的 `cursor` 优先（本端点既有形态），
// 否则取 SSE 标准的 `Last-Event-ID` 头（EventSource 重连自动携带）。
//
// 非法游标返回 ok=false ⇒ 调用方按 400 拒绝——判定口径归 sse.ParseCursor
// （空 = 无游标从头回放；合法十进制无符号整数 = 该游标；其余 = 非法）。
func deltaCursor(r *http.Request) (uint64, bool) {
	raw := r.URL.Query().Get("cursor")
	if raw == "" {
		raw = r.Header.Get("Last-Event-ID")
	}
	return sse.ParseCursor(raw)
}

// replayDelta 回放游标窗口：取该 session 的增量片段（按 ID 升序）。
//
// 回放只取一批；更早的窗口由推流侧续序补齐（推流从同一起点起读，去重
// 游标按事件 ID 幂等跳帧 ⇒ 重叠部分只写一次）。
func (s *DeltaStreamServer) replayDelta(ctx context.Context, session string, after uint64) []sse.Event {
	evs, _, err := s.src.Read(ctx, after, deltaStreamBatch)
	if err != nil {
		return nil // 回放失败：断流（消费方按降级路径补读）
	}
	return deltaSSEEvents(evs, session)
}

// pollDelta 推流侧：按节拍轮询数据源，把本 session 的增量片段喂给 Hub。
//
// 游标只进不退（推进到本批**全部事件**的最大 ID——与 DeltaBridge.Read 同一
// 口径，避免同一批里的非增量事件被反复扫描）。
func (s *DeltaStreamServer) pollDelta(ctx context.Context, hub *sse.Hub, session string, cursor uint64) {
	cur := cursor
	interval := s.pollInterval()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		evs, next, err := s.src.Read(ctx, cur, deltaStreamBatch)
		if err != nil {
			return // 源不可读：断流（消费方按降级路径补读）
		}
		for _, ev := range deltaSSEEvents(evs, session) {
			hub.Emit(ev)
		}
		if next > cur {
			cur = next
		}
		timer.Reset(interval)
	}
}

// heartbeat 心跳注释帧间隔（<=0 = 上游缺省 15s）。
func (s *DeltaStreamServer) heartbeat() time.Duration {
	if s.Heartbeat <= 0 {
		return sse.DefaultHeartbeat
	}
	return s.Heartbeat
}

// pollInterval 推流节拍（<=0 = 200ms）。
func (s *DeltaStreamServer) pollInterval() time.Duration {
	if s.Poll <= 0 {
		return 200 * time.Millisecond
	}
	return s.Poll
}

// deltaFrame SSE data 帧的 JSON 形状（事件 id + 原载荷）。
type deltaFrame struct {
	ID      uint64         `json:"id"`
	Payload map[string]any `json:"payload"`
}

// deltaSSEEvents 把事件窗口转成 SSE 事件：只留本 session 的增量片段，
// data 帧沿用既有 JSON 形状（id + 原载荷）。
func deltaSSEEvents(evs []eventbus.Event, session string) []sse.Event {
	out := make([]sse.Event, 0, len(evs))
	for _, ev := range evs {
		if ev.SessionID != session {
			continue
		}
		raw, err := json.Marshal(deltaFrame{ID: ev.ID, Payload: ev.Payload})
		if err != nil {
			continue // 载荷编不出来：不写坏帧（帧结构不可被数据破坏）
		}
		out = append(out, sse.Event{ID: ev.ID, Data: string(raw)})
	}
	return out
}

// DeltaStreamClient 消费方参考实现：SSE 长连接 + 断线降级游标补读。
//
// 去重与游标持久化是消费方义务（判据见包级文档）；本实现给参考形态——
// 宿主自建消费方时对照同一套判据。
type DeltaStreamClient struct {
	endpoint string
	session  string
	http     *http.Client

	mu     sync.Mutex
	cursor uint64
	seen   map[string]bool // （sessionID, 事件 id）去重集

	// SaveCursor 游标持久化回调（必填；宿主可用 TailCursorStore 形态——
	// 断线补读的起点是「已确认」游标，不持久化 = 断线即从头重放）。
	SaveCursor func(ctx context.Context, cursor uint64) error
	// OnDelta 增量片段回调（去重后；返回 error = 消费失败，流终止）。
	OnDelta func(ctx context.Context, sessionID string, payload map[string]any) error
	// OnError 断线/降级可见性（可选；静默吞等于「守卫看起来接上了」）。
	OnError func(err error)
	// MaxConsecutiveFailures 连续重连失败上限（超过即放弃重连并返回最后
	// 一次错误；<=0 = 缺省 DefaultMaxConsecutiveFailures）。
	MaxConsecutiveFailures int
}

// DefaultMaxConsecutiveFailures 增量流连续重连失败缺省上限：超过即放弃
// 重连并返回最后一次错误（退避 1s→30s 指数增长下约 2.5 分钟）。
const DefaultMaxConsecutiveFailures = 10

// NewDeltaStreamClient 装配消费方（endpoint/session/SaveCursor/OnDelta 必填）。
func NewDeltaStreamClient(endpoint, session string, startCursor uint64, saveCursor func(context.Context, uint64) error, onDelta func(context.Context, string, map[string]any) error) (*DeltaStreamClient, error) {
	if endpoint == "" || session == "" {
		return nil, errors.New("cluster: 增量消费方缺 endpoint/session")
	}
	if saveCursor == nil || onDelta == nil {
		return nil, errors.New("cluster: 增量消费方缺游标持久化/片段回调（补读起点与去重都无从谈起）")
	}
	return &DeltaStreamClient{
		endpoint: endpoint, session: session, cursor: startCursor,
		seen: map[string]bool{}, http: &http.Client{},
		SaveCursor: saveCursor, OnDelta: onDelta,
	}, nil
}

// Run 连接 SSE 并消费（阻塞；ctx 取消或连续重连失败达上限后返回最后一次
// 错误）。
//
// 断线自动重连：退避与失败上限归 oekit/concurrency/async.Supervise（指数
// 退避 1s→30s + 连续失败上限 + 放弃钩子）——固定 1s 退避在控制面抖动时
// 会退化成同步重连风暴。重连时从**已确认游标**重放——推送是 at-least-once，
// 去重保证不重。
func (c *DeltaStreamClient) Run(ctx context.Context) error {
	sup := async.Supervise(ctx, c.consumeOnce,
		async.WithTask("cluster.delta_stream_client"),
		async.WithRestartBackoff(time.Second, 30*time.Second),
		async.WithMaxConsecutiveFailures(c.maxFailures()),
		// 失败可见性：每次失败一次（重启钩子=可继续重试的失败，放弃钩子=
		// 达上限的失败）——不多不少一次，取消不报（取消是停机决定）。
		async.WithOnRestart(func(_ int64, cause error, _ time.Duration) {
			if c.OnError != nil {
				c.OnError(cause)
			}
		}),
		async.WithOnGiveUp(func(cause error) {
			if c.OnError != nil {
				c.OnError(cause)
			}
		}),
	)
	return sup.Wait()
}

// maxFailures 连续重连失败上限（<=0 = 缺省 DefaultMaxConsecutiveFailures）。
func (c *DeltaStreamClient) maxFailures() int {
	if c.MaxConsecutiveFailures <= 0 {
		return DefaultMaxConsecutiveFailures
	}
	return c.MaxConsecutiveFailures
}

// consumeOnce 一次连接的消费循环。
func (c *DeltaStreamClient) consumeOnce(ctx context.Context) error {
	url := fmt.Sprintf("%s?session=%s&cursor=%d", c.endpoint, c.session, c.cursor)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return errors.Wrap(err, "cluster: 增量流请求构造失败")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return errors.Wrap(err, "cluster: 增量流连接失败（降级补读由调用方触发）")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.Newf("cluster: 增量流端点非 200（%d）", resp.StatusCode)
	}
	// SSE 帧形态：`data: {json}` 单行一帧（服务端每片一行）。逐行读、
	// 去前缀、解 JSON——不引入 SSE 客户端库（最小参考实现）。
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue // 空行/注释行/id 行：SSE 帧边界，跳过
		}
		var frame struct {
			ID      uint64         `json:"id"`
			Payload map[string]any `json:"payload"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame); err != nil {
			return errors.Wrap(err, "cluster: 增量流帧解析失败（重连重放已确认游标）")
		}
		if err := c.handle(ctx, frame.ID, c.session, frame.Payload); err != nil {
			return err
		}
	}
	return errors.Wrap(sc.Err(), "cluster: 增量流读断（重连重放已确认游标）")
}

// handle 去重 → 回调 → 确认游标（顺序不可换：先确认后回调会把「没送达」
// 记成「已送达」）。
//
// 游标语义是「最后已见 id」（与 DeltaBridge.Read 的 ListAfter 同一口径：
// 读起点 = cursor，返回 id > cursor 的批次）——推进到 id 本身，不是 id+1。
// 写成 id+1 会在重连/降级补读时**跳过 id = cursor 的那一片**（服务端按
// id > cursor 读，那片永远不在任何批次里）——实测：注入一次游标持久化
// 失败即触发静默丢片（runtime#178 判据用例钉住）。
func (c *DeltaStreamClient) handle(ctx context.Context, id uint64, sessionID string, payload map[string]any) error {
	c.mu.Lock()
	key := sessionID + "/" + fmt.Sprint(id)
	if c.seen[key] {
		c.mu.Unlock()
		return nil // at-least-once 重放：幂等去重
	}
	c.seen[key] = true
	c.mu.Unlock()
	if err := c.OnDelta(ctx, sessionID, payload); err != nil {
		// 未送达 ⇒ 撤销去重标记：重连重放必须把这片**再投一次**，
		// 否则消费失败的那片被去重吞掉（丢失的另一种形态）。
		c.mu.Lock()
		delete(c.seen, key)
		c.mu.Unlock()
		return errors.Wrap(err, "cluster: 增量片段消费失败")
	}
	c.mu.Lock()
	if id > c.cursor {
		c.cursor = id
	}
	cur := c.cursor
	c.mu.Unlock()
	if err := c.SaveCursor(ctx, cur); err != nil {
		return errors.Wrap(err, "cluster: 游标持久化失败")
	}
	return nil
}

// ReadFallback 断线降级补读：与 DeltaBridge.Read 同一源、同一游标口径
// （长连接不可用时的主路径；判据见包级文档）。
func (c *DeltaStreamClient) ReadFallback(ctx context.Context, bridge *DeltaBridge, limit int) ([]eventbus.Event, uint64, error) {
	c.mu.Lock()
	cur := c.cursor
	c.mu.Unlock()
	evs, next, err := bridge.Read(ctx, cur, limit)
	if err != nil {
		return nil, cur, err
	}
	for _, ev := range evs {
		if err := c.handle(ctx, ev.ID, ev.SessionID, ev.Payload); err != nil {
			return nil, next, err
		}
	}
	return evs, next, nil
}
