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
