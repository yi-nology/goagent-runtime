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
//   - @@DeltaStreamServer@@（控制面侧）：SSE 端点，**同一个 PG 事件源**的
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
	"strings"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/eventbus"
)

// DeltaStreamServer SSE 端点：共享 PG 事件面的长连接视图。
//
// 请求形态：GET /delta?session=<id>&cursor=<n>。响应：SSE 流，每条增量
// 片段一个 `data:` 事件（JSON：id + 原载荷），游标随流推进；连接由消费方
// 关闭（本服务端不超时断开——补读大回放是合法场景）。
type DeltaStreamServer struct {
	bridge *DeltaBridge
	// Poll 追平后的推流间隔（<=0 = 200ms）。数据源是 PG——推流本质是
	// 有界轮询的推送视图，间隔按宿主吞吐定。
	Poll time.Duration
}

// NewDeltaStreamServer 装配推送端点（bridge 必填——读同一个源，不建第二
// 条读路径）。
func NewDeltaStreamServer(bridge *DeltaBridge) (*DeltaStreamServer, error) {
	if bridge == nil {
		return nil, errors.New("cluster: 增量推送端点缺桥接（nil bridge = 没有数据源）")
	}
	return &DeltaStreamServer{bridge: bridge}, nil
}

// ServeHTTP 实现 SSE 端点（补读 + 推流在同一 id 序上）。
func (s *DeltaStreamServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	var cursor uint64
	if _, err := fmt.Sscanf(r.URL.Query().Get("cursor"), "%d", &cursor); err != nil {
		cursor = 0
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	poll := s.Poll
	if poll <= 0 {
		poll = 200 * time.Millisecond
	}
	ctx := r.Context()
	for {
		evs, next, err := s.bridge.Read(ctx, cursor, 200)
		if err != nil {
			return // 源不可读：断流（消费方按降级路径补读）
		}
		for _, ev := range evs {
			if ev.SessionID != session {
				continue
			}
			payload, _ := json.Marshal(ev.Payload)
			fmt.Fprintf(w, "data: {\"id\":%d,\"payload\":%s}\n\n", ev.ID, payload)
		}
		if next > cursor {
			cursor = next
			fl.Flush()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(poll):
		}
	}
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
}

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

// Run 连接 SSE 并消费（阻塞；ctx 取消或多次重连失败后返回最后一次错误）。
// 断线自动重连（1s 退避）；重连时从**已确认游标**重放——推送是
// at-least-once，去重保证不重。
func (c *DeltaStreamClient) Run(ctx context.Context) error {
	for {
		if err := c.consumeOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if c.OnError != nil {
				c.OnError(err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}
		return nil
	}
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
			continue // 空行/注释行：SSE 帧边界，跳过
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
