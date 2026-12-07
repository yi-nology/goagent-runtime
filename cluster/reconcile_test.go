package cluster_test

import (
	"context"
	"testing"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/invocation"
	"github.com/yi-nology/goagent-kernel/taskboard"

	"github.com/yi-nology/goagent-runtime/cluster"
)

// fakeJournal 只实现 List（JournalTakeoverGate 的唯一判据输入）。
type fakeJournal struct {
	entries []invocation.Entry
	err     error
}

func (f *fakeJournal) Plan(context.Context, invocation.Entry) error { return nil }
func (f *fakeJournal) Get(context.Context, string, string) (invocation.Entry, error) {
	return invocation.Entry{}, invocation.ErrNotFound
}
func (f *fakeJournal) List(context.Context, string) ([]invocation.Entry, error) {
	return f.entries, f.err
}
func (f *fakeJournal) Advance(context.Context, string, string, invocation.State, invocation.Update) (invocation.Entry, error) {
	return invocation.Entry{}, nil
}

func TestJournalTakeoverGate(t *testing.T) {
	task := taskboard.Task{ID: "sess-1"}
	if gate := cluster.JournalTakeoverGate(nil); gate != nil {
		t.Fatal("nil 账本应返回 nil 闸")
	}
	cases := []struct {
		name    string
		entries []invocation.Entry
		want    bool
	}{
		{"空账本", nil, true},
		{"已回填", []invocation.Entry{{State: invocation.StateResultRecorded}}, true},
		{"已拒绝", []invocation.Entry{{State: invocation.StateRejected}}, true},
		{"计划未执行", []invocation.Entry{{State: invocation.StatePlanned}}, false},
		{"已批准未执行", []invocation.Entry{{State: invocation.StateApproved}}, false},
		{"执行中", []invocation.Entry{{State: invocation.StateExecuting}}, false},
		{"已施加未回填", []invocation.Entry{{State: invocation.StateApplied}}, false},
		{"结果未知", []invocation.Entry{{State: invocation.StateUncertain}}, false},
		{"执行失败（确定未施加）", []invocation.Entry{{State: invocation.StateFailed}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate := cluster.JournalTakeoverGate(&fakeJournal{entries: tc.entries})
			ok, err := gate(context.Background(), task)
			if err != nil {
				t.Fatalf("gate: %v", err)
			}
			if ok != tc.want {
				t.Fatalf("接管放行 = %v，want %v（entries=%+v）", ok, tc.want, tc.entries)
			}
		})
	}

	gate := cluster.JournalTakeoverGate(&fakeJournal{err: errors.New("journal down")})
	if ok, err := gate(context.Background(), task); err == nil || ok {
		t.Fatalf("账本读失败应 fail-closed: ok=%v err=%v", ok, err)
	}
}
