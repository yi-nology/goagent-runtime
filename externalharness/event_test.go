package externalharness

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/yi-nology/goagent-kernel/delegate"
)

type eventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *eventLog) observe(ev Event) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Event(nil), l.events...)
}

func TestObserverLifecycleCompleted(t *testing.T) {
	log := &eventLog{}
	ex, err := New(
		&fakeAdapter{scenario: "completed", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second},
		WithObserver(log.observe),
		WithMachine("machine-1"),
	)
	if err != nil {
		t.Fatal(err)
	}
	receipt, result, err := ex.Start(context.Background(), ref(), request())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	events := log.snapshot()
	if len(events) != 2 {
		t.Fatalf("事件数 = %d，want 2: %+v", len(events), events)
	}
	start, finish := events[0], events[1]
	if start.Type != EventStarted || finish.Type != EventFinished {
		t.Fatalf("事件顺序不对: %+v", events)
	}
	if start.Execution != ref().Execution || start.Attempt != ref().Attempt ||
		start.Executor != "fake" || start.Machine != "machine-1" {
		t.Fatalf("开始事件身份不对: %+v", start)
	}
	if finish.Receipt.Status != receipt.Status || finish.Result.Lifecycle != result.Lifecycle {
		t.Fatalf("收口事件事实不对: %+v", finish)
	}
	if finish.Err != nil || !finish.EndedAt.After(finish.StartedAt) {
		t.Fatalf("收口事件收尾不对: %+v", finish)
	}
}

func TestObserverCancelled(t *testing.T) {
	dir := t.TempDir()
	startedFile := filepath.Join(dir, "started")
	log := &eventLog{}
	ex, err := New(
		&fakeAdapter{scenario: "sleep", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second, startedFile: startedFile},
		WithObserver(log.observe),
	)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = ex.Start(context.Background(), ref(), request())
	}()
	waitFile(t, startedFile, 5*time.Second)
	if err := ex.Cancel(context.Background(), ref()); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("取消后执行未收敛")
	}
	events := log.snapshot()
	if len(events) != 2 {
		t.Fatalf("事件数 = %d，want 2: %+v", len(events), events)
	}
	finish := events[1]
	if finish.Type != EventFinished || finish.Result.Lifecycle != delegate.LifecycleCancelled {
		t.Fatalf("取消事件不对: %+v", finish)
	}
	if finish.Err != nil {
		t.Fatalf("取消应是合法结果而不是基础设施故障: %v", finish.Err)
	}
}

// badArgvAdapter 让进程托管在启动阶段失败（argv 不存在）。
type badArgvAdapter struct{ *fakeAdapter }

func (badArgvAdapter) Invocation(context.Context, delegate.Request) (Invocation, error) {
	return Invocation{Argv: []string{"/definitely/not/a/real/binary"}}, nil
}

func TestObserverInfraFailure(t *testing.T) {
	log := &eventLog{}
	ex, err := New(
		badArgvAdapter{fakeAdapter: &fakeAdapter{policy: delegate.ResumeUnsupported}},
		WithObserver(log.observe),
		WithMachine("machine-1"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ex.Start(context.Background(), ref(), request()); err == nil {
		t.Fatal("进程启动失败应上抛基础设施故障")
	}
	events := log.snapshot()
	if len(events) != 2 {
		t.Fatalf("事件数 = %d，want 2: %+v", len(events), events)
	}
	finish := events[1]
	if finish.Type != EventFinished || finish.Err == nil {
		t.Fatalf("基础设施故障收口事件不对: %+v", finish)
	}
}

// usageAdapter 给 fakeAdapter 加 UsageReporter。
type usageAdapter struct{ *fakeAdapter }

func (usageAdapter) Usage(Invocation, RunOutput) (Usage, bool) {
	return Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10}, true
}

func TestObserverUsageReported(t *testing.T) {
	log := &eventLog{}
	ex, err := New(
		usageAdapter{fakeAdapter: &fakeAdapter{scenario: "completed", policy: delegate.ResumeUnsupported, timeout: 10 * time.Second}},
		WithObserver(log.observe),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ex.Start(context.Background(), ref(), request()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	events := log.snapshot()
	if len(events) != 2 {
		t.Fatalf("事件数 = %d，want 2", len(events))
	}
	finish := events[1]
	if !finish.UsageReported || finish.Usage.TotalTokens != 10 ||
		finish.Usage.PromptTokens != 7 || finish.Usage.CompletionTokens != 3 {
		t.Fatalf("用量事件不对: %+v", finish)
	}
}
