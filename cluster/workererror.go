package cluster

// workererror.go —— worker 路径失败观测出口与节流（issue #127）。
//
// 为什么要这个面：worker 路径上有两类失败被**静默吞掉**——任务板 List 失败
// （当作「无任务」继续睡）与结果收场 Finish 失败（裸 return，任务保持可恢复
// 等接管重跑）。两类失败都**不产生事件**，而 Observer 只看事件面 ⇒ PG 抖动时
// 整个集群集体空转、或某任务跨副本无限重试，从外部**完全不可诊断**。
//
// 本文件只加**观测出口**，不动重试/接管判据（issue 边界）：失败后 worker
// 仍按原纪律重试/归还任务，只是不再「静默」。

import (
	"context"
	"sync"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-runtime/pgstore"
)

// worker 失败阶段词表（宿主回调的 phase 参数取值；稳定词表，宿主可按此分流）。
const (
	// phaseWorkerList 任务板 List 失败（认领面读不到任务 ⇒ 本拍无活可干）。
	phaseWorkerList = "list"
	// phaseWorkerFinish 结果收场 Finish 失败（写事件 + 完成任务整批回滚）。
	phaseWorkerFinish = "finish"
)

// workerErrorBackoff 连续失败的退避窗口（同一会话同一阶段）。
//
// 为什么是 30s：worker 每个拍（PollInterval，默认亚秒级）都会重试一次，不
// 节流 ⇒ 同一处失败每拍回调一次，观测面被噪音淹没。30s 足够让宿主看清
// 「在持续失败」，又不至于把别的失败挤掉。
const workerErrorBackoff = 30 * time.Second

// workerErrorMaxStates 节流器保留的条目上限（防长跑进程无界增长）。
//
// 成功一次即清零 ⇒ 正常情况下条目数 ≈ 当前在失败的会话数；上限只是兜底。
const workerErrorMaxStates = 1024

// resultFinisher 结果收场面：写结果事件 + 完成任务（**同一事务**）。
//
// 为什么抽成窄接口：pgstore.Store 是具体类型（11 面门面），而收场失败是
// worker 路径最需要观测的一条失败（issue #127）——没有注入点就没法在仓内用
// fake 注入「持续失败」来证明回调被调、错误不被吞。
type resultFinisher interface {
	Finish(ctx context.Context, req pgstore.FinishRequest) error
}

// workerErrorSink worker 失败观测出口 + 节流器。
//
// 节流口径：**同一会话同一阶段**的连续失败——首次立刻上报；此后同一退避
// 窗口内只报一次（累计次数进错误文本）；窗口到期再报一次（次数继续累加）。
// 成功一次即清零（下次失败重新立刻上报）。
type workerErrorSink struct {
	mu       sync.Mutex
	onError  func(err error, phase string)
	interval time.Duration
	now      func() time.Time
	states   map[string]*workerFailState
}

// workerFailState 一个（阶段 × 会话）的连续失败计数。
type workerFailState struct {
	count    int
	reported time.Time
}

// newWorkerErrorSink 装配节流器（onError 为 nil ⇒ 什么都不报）。
func newWorkerErrorSink(onError func(err error, phase string), interval time.Duration) *workerErrorSink {
	return &workerErrorSink{
		onError:  onError,
		interval: interval,
		now:      time.Now,
		states:   map[string]*workerFailState{},
	}
}

// report 上报一条失败（节流口径：同 key 的连续失败只在首次与退避到期时上报）。
func (s *workerErrorSink) report(key, phase string, err error) {
	if s == nil || s.onError == nil {
		return
	}
	now := s.now()
	s.mu.Lock()
	st := s.states[key]
	if st == nil {
		if len(s.states) >= workerErrorMaxStates {
			s.evictOldestLocked()
		}
		st = &workerFailState{}
		s.states[key] = st
	}
	st.count++
	count := st.count
	due := count == 1 || now.Sub(st.reported) >= s.interval
	if due {
		st.reported = now
	}
	s.mu.Unlock()
	if !due {
		return
	}
	// 计数进错误文本：宿主据此知道「不是偶发一次」。错误链保住
	//（errors.Is/As 仍可判到原始错）。
	s.onError(errors.Wrapf(err, "cluster: worker %s 连续失败 %d 次", phase, count), phase)
}

// reset 清零某个 key 的连续失败计数（成功一次即清）。
func (s *workerErrorSink) reset(key string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.states, key)
	s.mu.Unlock()
}

// evictOldestLocked 淘汰最久没上报的条目（保上限；调用方持锁）。
func (s *workerErrorSink) evictOldestLocked() {
	oldestKey := ""
	var oldest time.Time
	first := true
	for k, st := range s.states {
		if first || st.reported.Before(oldest) {
			oldestKey, oldest, first = k, st.reported, false
		}
	}
	if oldestKey != "" {
		delete(s.states, oldestKey)
	}
}

// workerErrorKey 节流键：阶段 × 会话（列表阶段无会话 ⇒ 空）。
func workerErrorKey(phase, sessionID string) string {
	return phase + "\x00" + sessionID
}

// reportWorkerError 上报一条被吞掉的 worker 失败（节流口径）。
//
// sessionID 为空 = 与会话无关的失败（如任务板 List 读不到任务）。
func (env *execEnv) reportWorkerError(err error, phase, sessionID string) {
	if env == nil || env.workerErrors == nil {
		return
	}
	env.workerErrors.report(workerErrorKey(phase, sessionID), phase, err)
}

// resetWorkerError 清零某个（阶段 × 会话）的连续失败计数（成功一次即清）。
func (env *execEnv) resetWorkerError(phase, sessionID string) {
	if env == nil || env.workerErrors == nil {
		return
	}
	env.workerErrors.reset(workerErrorKey(phase, sessionID))
}
