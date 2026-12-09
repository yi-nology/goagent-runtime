package localfs

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"
	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore"
	"github.com/yi-nology/goagent-runtime/artifactstore/artifactstoretest"
)

func TestContract(t *testing.T) {
	artifactstoretest.Run(t, func(t *testing.T) artifactstoretest.Harness {
		store, err := Open(t.TempDir())
		if err != nil {
			t.Fatalf("Open 失败：%v", err)
		}
		return artifactstoretest.Harness{
			Store: store,
			Corrupt: func(_ context.Context, ref artifact.Ref) error {
				return os.WriteFile(store.ContentPath(ref.ID), []byte("tampered"), 0o640)
			},
		}
	})
}

func TestOpenRejectsEmptyRoot(t *testing.T) {
	if _, err := Open("   "); err == nil {
		t.Fatal("空根目录应被拒绝")
	}
}

func TestIDCannotEscapeRoot(t *testing.T) {
	root := t.TempDir()
	store, err := Open(root)
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	ref, err := store.Put(context.Background(), artifactstore.PutRequest{
		ID:       "../../etc/passwd",
		Producer: artifact.Producer{ExecutionID: "run", AttemptID: 1},
	}, strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("非法形状的 ID 应被当作普通字符串处理：%v", err)
	}
	path := store.ContentPath(ref.ID)
	rel, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatalf("Rel 失败：%v", err)
	}
	if strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatalf("内容落盘逃出根目录：%s", path)
	}
}

func TestContentPathIsStable(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	if store.ContentPath("a/b") != store.ContentPath("a/b") {
		t.Fatal("同一 ID 的内容路径不稳定")
	}
	if store.ContentPath("a/b") == store.ContentPath("a/c") {
		t.Fatal("不同 ID 的内容路径撞车")
	}
}

func TestResolveExistingWriteRespectsCanceledContext(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, err = store.resolveExistingWrite(ctx, artifactstore.PutRequest{
		ID:       "missing-meta",
		Producer: artifact.Producer{ExecutionID: "run", AttemptID: 1},
	}, artifact.NewRef("missing-meta", []byte("x")), errors.New("rename failed"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消 ctx 应立即返回 context.Canceled，实得：%v", err)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("已取消 ctx 不应空等重试窗口，耗时：%s", elapsed)
	}
}

// TestTombstoneKeepsRecordButRecyclesContent 墓碑化：内容被回收，读面报
// ErrNotFound（不假装还在），但登记信息仍可回查（对账可查，不物理消失）。
func TestTombstoneKeepsRecordButRecyclesContent(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	ctx := context.Background()
	ref, err := store.Put(ctx, artifactstore.PutRequest{
		ID:       "a1",
		Meta:     artifactstore.Meta{Kind: "report", Title: "报告"},
		Producer: artifact.Producer{ExecutionID: "run-1", AttemptID: 2},
	}, strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("Put 失败：%v", err)
	}
	contentPath := store.ContentPath(ref.ID)
	if _, err := os.Stat(contentPath); err != nil {
		t.Fatalf("内容应已落盘：%v", err)
	}

	if err := store.Tombstone(ctx, ref); err != nil {
		t.Fatalf("墓碑化失败：%v", err)
	}
	// 内容被回收。
	if _, err := os.Stat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("墓碑化后内容应被回收，实得 err=%v", err)
	}
	// 读面不假装还在。
	if _, err := store.Get(ctx, ref); !errors.Is(err, artifactstore.ErrNotFound) {
		t.Fatalf("墓碑化后 Get 应报 ErrNotFound，实得 %v", err)
	}
	if _, err := store.Stat(ctx, ref); !errors.Is(err, artifactstore.ErrNotFound) {
		t.Fatalf("墓碑化后 Stat 应报 ErrNotFound，实得 %v", err)
	}
	refs, err := store.List(ctx, artifact.Producer{ExecutionID: "run-1", AttemptID: 2})
	if err != nil {
		t.Fatalf("List 失败：%v", err)
	}
	if len(refs) != 0 {
		t.Fatalf("墓碑化的产物不应再出现在活视图里，实得 %+v", refs)
	}
	// 墓碑可回查。
	info, err := store.TombstoneRecord(ctx, ref)
	if err != nil {
		t.Fatalf("读墓碑失败：%v", err)
	}
	if info.Ref.ID != ref.ID || !info.Ref.Digest.Equal(ref.Digest) {
		t.Fatalf("墓碑里的引用不对：%+v", info.Ref)
	}
	if info.Meta.Kind != "report" || info.Producer.ExecutionID != "run-1" || info.Producer.AttemptID != 2 {
		t.Fatalf("墓碑里的登记信息不对：%+v", info)
	}
	if info.TombstonedAt.IsZero() {
		t.Fatalf("墓碑应带墓碑时刻")
	}
	// 没有墓碑的产物 ⇒ ErrNotFound（读面不假装有）。
	other, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	never, err := other.Put(ctx, artifactstore.PutRequest{
		ID:       "never-tombstoned",
		Producer: artifact.Producer{ExecutionID: "run-x", AttemptID: 1},
	}, strings.NewReader("x"))
	if err != nil {
		t.Fatalf("Put 失败：%v", err)
	}
	if _, err := store.TombstoneRecord(ctx, never); !errors.Is(err, artifactstore.ErrNotFound) {
		t.Fatalf("未墓碑化的产物读墓碑应报 ErrNotFound，实得 %v", err)
	}
}
