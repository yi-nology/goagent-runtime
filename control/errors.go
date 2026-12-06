package control

import "github.com/oekit/pkg/errors"

// 错误哨兵（判定方按 errors.Is 认人）。
var (
	// ErrNotFound 会话控制状态不存在（还没 Declare / Submit 过）。
	ErrNotFound = errors.New("control: 会话控制状态不存在")
	// ErrStale 控制状态版本已变化（CAS 失败；调用方应重读后重试）。
	ErrStale = errors.New("control: 控制状态版本已变化（CAS 失败）")
	// ErrStateConflict 当前控制状态不接受这条指令（如已暂停时再次 Pause）。
	// 与 kernel 的 rejected_* 分开：后者是指令裁决，这是宿主状态前置条件。
	ErrStateConflict = errors.New("control: 当前控制状态与该指令冲突")
	// ErrInvalidRequest 指令请求不自洽（内容/类型/目标不匹配）。
	ErrInvalidRequest = errors.New("control: 控制指令请求不合法")
	// ErrIDConflict 同一指令 ID 携带了不同的指令内容（幂等键被复用）。
	ErrIDConflict = errors.New("control: 指令 ID 已存在且内容不同（幂等键被复用）")
	// ErrNilStore 没有注入控制面存储。
	ErrNilStore = errors.New("control: 没有注入控制面存储")
	// ErrQueueItemNotFound 队列条目不存在。
	ErrQueueItemNotFound = errors.New("control: 会话队列条目不存在")
	// ErrNotConfigured 运行时没有装配控制面（Session 控制入口用）。
	ErrNotConfigured = errors.New("control: 运行时没有装配控制面")
)
