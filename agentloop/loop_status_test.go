package agentloop_test

import (
	"context"
	"testing"

	kerrors "github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/chat"
)

// 本文件是「Result 自述口径」的判据面（issue #130）。
//
// 失败路径发的事件说 failed、落的快照说 failed，返回的 Result 不得还自述
// running——三处口径两张皮时，以 res.Status 为准的调用方（事件监听侧、
// Result 聚合侧、测试断言侧）拿到的是一份「自述 running」的失败结果。

// TestModelFailureResultStatusFailed 模型调用失败 ⇒ Result 自述 failed。
//
// 反向验证：把模型失败路径的 st.res.Status 赋值去掉 ⇒ 本用例转红
// （got=running want=failed），与 issue 描述的「Result 自述 running」同形。
func TestModelFailureResultStatusFailed(t *testing.T) {
	m := &fakeModel{errAt: 0} // 首次调用即报错（errAt 零值 = 注入错误）
	c := &counter{}
	l, _ := newGatedLoop(t, m, c, roundguard.Budget{MaxRounds: 4}, false, nil)

	res, err := l.Run(context.Background(), "sess-model-fail", "开始")
	if err == nil {
		t.Fatal("模型失败必须上抛错误")
	}
	if res == nil {
		t.Fatal("失败路径必须与错误并存返回 Result（宿主与错误并存时读它）")
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("模型失败时 Result 自述应为 failed，got %q", res.Status)
	}
	if c.count() != 0 {
		t.Fatalf("模型失败时副作用不得施加，执行计数应 0，got %d", c.count())
	}
}

// TestApprovalGateFailureResultStatusFailed 审批闸失败 ⇒ Result 自述 failed。
//
// 审批闸失败路径同样「发 failed 事件但不落 res.Status」——与模型失败路径
// 同口径缺口，本单一并对齐（issue #130 切片 2：盘点 drive() 其它失败路径）。
func TestApprovalGateFailureResultStatusFailed(t *testing.T) {
	m := &fakeModel{errAt: -1, script: []chat.ChatResponse{
		{ToolCalls: []chat.ToolCall{{ID: "call-1", Name: "calc", Arguments: "{}"}}},
	}}
	c := &counter{}
	g := &approvalGateSpy{err: kerrors.New("审批服务不可达")}
	l, _ := newGatedLoop(t, m, c, roundguard.Budget{MaxRounds: 4}, true, g.gate)

	res, err := l.Run(context.Background(), "sess-gate-fail", "开始")
	if err == nil {
		t.Fatal("闸失败必须 fail-closed 上抛")
	}
	if res == nil {
		t.Fatal("失败路径必须与错误并存返回 Result")
	}
	if res.Status != contract.StatusFailed {
		t.Fatalf("闸失败时 Result 自述应为 failed，got %q", res.Status)
	}
	if c.count() != 0 {
		t.Fatalf("闸失败后副作用不得施加，执行计数应 0，got %d", c.count())
	}
}
