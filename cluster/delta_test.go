package cluster

import (
	"context"
	"sync"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/eventbus"

	"github.com/yi-nology/goagent-runtime/agentloop"
)

type recordingStore struct {
	mu  sync.Mutex
	evs []eventbus.Event
	err error
}

func (s *recordingStore) Insert(_ context.Context, ev eventbus.Event) (uint64, error) {
	if s.err != nil {
		return 0, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, ev.Clone())
	return uint64(len(s.evs)), nil
}

func TestDurableDeltaSinkPublishesIdentity(t *testing.T) {
	store := &recordingStore{}
	pub := eventbus.NewDurablePublisher(eventbus.New(), store)
	sink := DurableDeltaSink(pub, "exec-1", "machine-7")

	payload := map[string]any{"kind": "text", "text": "hello"}
	sink(context.Background(), "sess-1", payload)
	if len(store.evs) != 1 {
		t.Fatalf("应落库 1 条增量，实际 %d", len(store.evs))
	}
	ev := store.evs[0]
	if ev.Type != agentloop.EventContentDelta || ev.SessionID != "sess-1" {
		t.Fatalf("事件身份不对：%+v", ev)
	}
	if ev.Payload["text"] != "hello" || ev.Payload["executor"] != "exec-1" || ev.Payload["machine"] != "machine-7" {
		t.Fatalf("载荷/身份不对：%+v", ev.Payload)
	}
	// 发布后改原载荷不得写穿已落库行。
	payload["text"] = "mutated"
	if store.evs[0].Payload["text"] != "hello" {
		t.Fatal("落库行被调用方后续改写写穿")
	}
}

func TestDurableDeltaSinkDropsOnStoreFailure(t *testing.T) {
	store := &recordingStore{err: errors.New("store down")}
	pub := eventbus.NewDurablePublisher(eventbus.New(), store)
	sink := DurableDeltaSink(pub, "exec-1", "machine-7")
	// DeltaSink 无错误通道：store 故障应被 DurablePublisher 走 OnDrop，
	// 这里只要求不 panic、不伪造落库。
	sink(context.Background(), "sess-1", map[string]any{"text": "x"})
	if len(store.evs) != 0 {
		t.Fatalf("失败路径不应留行：%+v", store.evs)
	}
}

func TestDurableDeltaSinkNilPublisherIsNoop(t *testing.T) {
	sink := DurableDeltaSink(nil, "", "")
	sink(context.Background(), "sess-1", map[string]any{"text": "x"})
}
