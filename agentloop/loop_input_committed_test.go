package agentloop_test

import (
	"context"
	"testing"

	"github.com/oagentkit/agent/roundguard"

	"github.com/yi-nology/goagent-runtime/agentloop"
	"github.com/yi-nology/goagent-runtime/chat"
)

// 本文件钉住「本轮用户输入是否已 commit 进历史」的判据（issue #233）：
// 集群形态的崩溃接管 / 失败重试据此决定走 Run（追加输入）还是 Resume
// （不追加）——判据错了，用户输入就会被重复追加进会话历史。

// TestInputCommitted 「本轮用户输入是否已 commit 进历史」的判据
// （issue #233 的分派依据）：快照历史里有同内容的用户消息 ⇒ 已 commit；
// 换一份输入 / 没有快照 / 空输入 ⇒ 未 commit。
func TestInputCommitted(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{{Content: "终答"}}}
	c := &counter{}
	l, mem := newTestLoop(t, m, c, roundguard.Budget{MaxRounds: 2})
	ctx := context.Background()
	if _, err := l.Run(ctx, "sess-input", "数一下库存"); err != nil {
		t.Fatalf("Run 失败: %v", err)
	}
	snap, err := mem.Checkpoints().Load(ctx, "sess-input")
	if err != nil {
		t.Fatalf("读快照失败: %v", err)
	}
	if !agentloop.InputCommitted(&snap, "数一下库存") {
		t.Fatal("历史里已有该用户输入，应判已 commit")
	}
	if agentloop.InputCommitted(&snap, "换一句输入") {
		t.Fatal("历史里没有该用户输入，不得判已 commit")
	}
	if agentloop.InputCommitted(nil, "数一下库存") {
		t.Fatal("没有快照不得判已 commit")
	}
	if agentloop.InputCommitted(&snap, "") {
		t.Fatal("空输入不得判已 commit")
	}
}
