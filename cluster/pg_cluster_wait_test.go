package cluster_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

// 本文件是「等待归属面」的判据面（issue #126）。
//
// 等待起点是**每次投递**的属性，而 sessionID 是长期会话身份——同一会话的
// 第 2 轮与第 1 轮共用一个 ID。单槽登记会被后一次投递覆盖 ⇒ 先到的等待方
// 从后一轮的起点开始扫，先撞上后一轮的结果——拿到的是别人的结果。

// echoModel 合成模型面：首轮请求工具，之后把**本轮**的用户输入原样当终答。
//
// 为什么需要它：等待归属的判据是「哪一轮的结果」——终答必须**逐轮可区分**
// （两轮都返回同一个固定终答时，断言抓不到「拿到别人的结果」）。
type echoModel struct {
	mu    sync.Mutex
	calls int
}

func (m *echoModel) Chat(_ context.Context, req chat.ChatRequest) (chat.ChatResponse, error) {
	m.mu.Lock()
	m.calls++
	n := m.calls
	m.mu.Unlock()
	last := ""
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleUser {
			last = msg.Content
		}
	}
	for _, msg := range req.Messages {
		if msg.Role == chat.RoleTool {
			return chat.ChatResponse{Content: last}, nil
		}
	}
	// 历史里还没有工具结果 ⇒ 这是本轮的第一问：请求一个工具（走完工具面）。
	return chat.ChatResponse{ToolCalls: []chat.ToolCall{{
		ID: fmt.Sprintf("call-%d", n), Name: "计数器", Arguments: "{}",
	}}}, nil
}

// TestClusterWaitRoundAttribution 同会话两轮投递，等待方按投递顺序一一配对：
// 第一次 Wait 拿第一轮、第二次 Wait 拿第二轮。
//
// 反向验证：把等待起点改回单槽（后一轮覆盖前一轮）⇒ 第一次 Wait 拿到的是
// 第二轮的结果（got=第二轮 want=第一轮），与 issue 描述的「拿到上一轮的
// 结果」同形。
func TestClusterWaitRoundAttribution(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	c, err := cluster.New(ctx, cluster.Config{
		Model:        &echoModel{},
		Tools:        []pipeline.Tool{countingTool("计数器", &applied)},
		Workers:      1,
		PollInterval: 100 * time.Millisecond,
		WaitTimeout:  30 * time.Second,
		Schema:       schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("启动 worker 池失败: %v", err)
	}

	const sess = "sess-wait-round"
	// 第一轮：投递 → 等它跑完（用 WaitSince 等，不吃本地的等待起点队列）。
	cursor0, err := c.ResultCursor(ctx)
	if err != nil {
		t.Fatalf("读事件面水位线失败: %v", err)
	}
	if err := c.Submit(ctx, sess, "第一轮"); err != nil {
		t.Fatalf("投递第一轮失败: %v", err)
	}
	first, err := c.WaitSince(ctx, sess, cursor0)
	if err != nil {
		t.Fatalf("等第一轮结果失败: %v", err)
	}
	if first.Final != "第一轮" {
		t.Fatalf("第一轮终答不对: got=%q", first.Final)
	}

	// 第二轮：同一会话再投一次（任务已终态 ⇒ 重开同一任务）。
	cursor1, err := c.ResultCursor(ctx)
	if err != nil {
		t.Fatalf("读事件面水位线失败: %v", err)
	}
	if err := c.Submit(ctx, sess, "第二轮"); err != nil {
		t.Fatalf("投递第二轮失败: %v", err)
	}
	second, err := c.WaitSince(ctx, sess, cursor1)
	if err != nil {
		t.Fatalf("等第二轮结果失败: %v", err)
	}
	if second.Final != "第二轮" {
		t.Fatalf("第二轮终答不对: got=%q", second.Final)
	}

	// 现在两次投递的等待起点都在队列里（两次 Submit、零次 Wait 消费过）：
	// 两个 Wait 必须按投递顺序一一配对，各拿各轮的结果。
	res1, err := c.Wait(ctx, sess)
	if err != nil {
		t.Fatalf("第一次等待失败: %v", err)
	}
	if res1.Final != "第一轮" {
		t.Fatalf("第一次等待必须拿第一轮的结果，got=%q", res1.Final)
	}
	res2, err := c.Wait(ctx, sess)
	if err != nil {
		t.Fatalf("第二次等待失败: %v", err)
	}
	if res2.Final != "第二轮" {
		t.Fatalf("第二次等待必须拿第二轮的结果，got=%q", res2.Final)
	}
}

// TestClusterSubmitRejectsTooManyPendingWaits 未消费的等待起点堆到上限 ⇒
// 响亮拒绝新的投递（不静默丢起点——丢了那一轮的结果就会被下一次 Wait 误取）。
func TestClusterSubmitRejectsTooManyPendingWaits(t *testing.T) {
	dsn := requireDSN(t)
	schema := testSchema(t, dsn)
	ctx := context.Background()

	var applied atomic.Int64
	c, err := cluster.New(ctx, cluster.Config{
		Model:   &echoModel{},
		Tools:   []pipeline.Tool{countingTool("计数器", &applied)},
		Workers: 1,
		Schema:  schema,
	}, dsn)
	if err != nil {
		t.Fatalf("装配 cluster 失败: %v", err)
	}
	defer c.Close()
	// 刻意**不** Start：没有 worker 认领 ⇒ 任务停在 open ⇒ 重复投递是幂等的
	// （等待起点一条条堆起来）。

	capped := false
	for i := 0; i < 500; i++ {
		err := c.Submit(ctx, "sess-cap", "堆一点")
		if err == nil {
			continue
		}
		if !strings.Contains(err.Error(), "串行化") {
			t.Fatalf("第 %d 次投递的失败原因须点明「按会话串行化」，got %v", i+1, err)
		}
		capped = true
		break
	}
	if !capped {
		t.Fatal("未消费的等待起点堆到上限后必须拒绝新的投递（不得静默丢起点）")
	}
}
