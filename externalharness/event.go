package externalharness

import (
	"time"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// EventType 外部执行生命周期事件类型（宿主回调面；不是 eventbus 词表）。
type EventType string

const (
	// EventStarted 一次外部执行开始（进程即将托管）。
	EventStarted EventType = "external_harness_started"
	// EventFinished 一次外部执行收口（含 cancelled/timeout/failed/refused）。
	EventFinished EventType = "external_harness_finished"
)

// Event 一次外部执行的观测事件。
//
// 这是**回调面**，不是第二套状态机：状态/完整性/可知性全部来自
// delegate.Receipt/Result（kernel 判据）；宿主可把它映射到 eventbus 或
// Trace 的 `execution_result`（run_id 用 Execution 字符串；Usage 数来自
// 可选的 UsageReporter，解析不到时 UsageReported=false——不补零）。
type Event struct {
	// Type 事件类型。
	Type EventType
	// Execution / Attempt 委派身份（与 delegate.ExecutionRef 同源）。
	Execution delegate.ExecutionID
	Attempt   delegate.AttemptID
	// Executor 执行器身份（Adapter ID）。
	Executor string
	// Machine 执行机身份（WithMachine；空 = 未声明）。
	Machine string
	// Session 外部会话标识（回执/结果回报时）。
	Session delegate.ExternalSessionID
	// Receipt / Result 收口事实（仅 Finished 有值；kernel 类型原样搬运）。
	Receipt delegate.Receipt
	Result  delegate.Result
	// Usage / UsageReported Adapter 解析出的 Token 用量与可知性。
	Usage         Usage
	UsageReported bool
	// StartedAt / EndedAt 执行起止。
	StartedAt time.Time
	EndedAt   time.Time
	// Err 基础设施故障（进程没跑起来/契约校验失败）；Result 自身失败用
	// Result.Lifecycle 表达，不混进 Err。
	Err error
}

// Observer 外部执行事件回调（宿主注入；nil = 不出事件）。
type Observer func(Event)

// WithObserver 注入生命周期事件回调。
func WithObserver(o Observer) Option {
	return func(e *Executor) error {
		e.observer = o
		return nil
	}
}

// WithMachine 声明执行机身份（注进事件 machine 键）。
func WithMachine(machine string) Option {
	return func(e *Executor) error {
		e.machine = machine
		return nil
	}
}
