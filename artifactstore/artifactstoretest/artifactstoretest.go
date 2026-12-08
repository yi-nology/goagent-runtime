// Package artifactstoretest —— 产物存储 SPI 的共享契约套件。
//
// 生命周期: Experimental（v0.12.0 定级）。
//
// 适配器（本地文件系统 / 对象存储 / 宿主自研）实现 `artifactstore.Store` 后，
// 把 `Run` 接进自己的测试即可验收契约。套件**只判语义、不提供实现**：实现错
// 哪一条就红在哪一条；适配器跑不起来（open 失败）一律 `t.Fatalf`，不 `t.Skip`
// ——显式接入套件就是声明「我要满足这份契约」，跳过等于把「没测过」伪装成
// 「通过了」。
//
// `Harness.Corrupt` 必须由适配器提供：绕过 SPI 把已登记内容改成不同字节，
// 用于验证 `Get` 的读前摘要校验。没有这个钩子，「摘要不符拒收」那条用例
// 就没有可观测差异（正常路径永远摘要一致）。
package artifactstoretest

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore"
)

// Harness 是适配器暴露给套件的测试面。
type Harness struct {
	// Store 被测实现。
	Store artifactstore.Store
	// Corrupt 绕过 SPI 篡改已登记内容（保留 ID 与登记摘要，改字节）。
	Corrupt func(ctx context.Context, ref artifact.Ref) error
}

// Run 跑完整契约套件。open 每个子测试调用一次，返回干净的存储。
func Run(t *testing.T, open func(t *testing.T) Harness) {
	if open == nil {
		t.Fatal("artifactstoretest: open 为空（没有可测实现）")
	}
	ctx := context.Background()

	t.Run("PutGetRoundtrip", func(t *testing.T) {
		h := open(t)
		ref := mustPut(t, h.Store, artifactstore.PutRequest{
			ID:       "report/roundtrip",
			Meta:     artifactstore.Meta{Kind: "report", Title: "roundtrip", MIME: "text/plain"},
			Producer: producer("run-1", 1),
		}, "hello artifact")
		if ref.ID != "report/roundtrip" {
			t.Fatalf("Put 返回 ID = %q", ref.ID)
		}
		if err := ref.Digest.Validate(); err != nil {
			t.Fatalf("Put 返回摘要非法：%v", err)
		}
		got := mustRead(t, h.Store, ref)
		if got != "hello artifact" {
			t.Fatalf("Get 内容 = %q", got)
		}
	})

	t.Run("PutIsIdempotentForSameContent", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{ID: "log/idem", Producer: producer("run-1", 1)}
		first := mustPut(t, h.Store, req, "same bytes")
		second := mustPut(t, h.Store, req, "same bytes")
		if !first.Digest.Equal(second.Digest) || first.ID != second.ID {
			t.Fatalf("同内容重复写入不幂等：%v vs %v", first, second)
		}
	})

	t.Run("OverwriteWithDifferentContentIsRejected", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{ID: "log/immutable", Producer: producer("run-1", 1)}
		mustPut(t, h.Store, req, "v1")
		_, err := h.Store.Put(ctx, req, strings.NewReader("v2"))
		if !errors.Is(err, artifactstore.ErrImmutable) {
			t.Fatalf("覆盖写应返回 ErrImmutable，实际 %v", err)
		}
		mustReadEqual(t, h.Store, artifact.Ref{ID: req.ID, Digest: artifact.NewDigest([]byte("v1"))}, "v1")
	})

	t.Run("SameContentDifferentRegistrationConflicts", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{ID: "log/meta", Producer: producer("run-1", 1)}
		mustPut(t, h.Store, req, "bytes")
		other := req
		other.Producer = producer("run-1", 2)
		if _, err := h.Store.Put(ctx, other, strings.NewReader("bytes")); !errors.Is(err, artifactstore.ErrMetadataConflict) {
			t.Fatalf("同内容不同生产者应返回 ErrMetadataConflict，实际 %v", err)
		}
	})

	t.Run("UnknownArtifactIsNotFound", func(t *testing.T) {
		h := open(t)
		ref := artifact.NewRef("missing/id", []byte("x"))
		if _, err := h.Store.Get(ctx, ref); !errors.Is(err, artifactstore.ErrNotFound) {
			t.Fatalf("未知产物应返回 ErrNotFound，实际 %v", err)
		}
		if _, err := h.Store.Stat(ctx, ref); !errors.Is(err, artifactstore.ErrNotFound) {
			t.Fatalf("未知产物 Stat 应返回 ErrNotFound，实际 %v", err)
		}
	})

	t.Run("StaleRefIsRejected", func(t *testing.T) {
		h := open(t)
		ref := mustPut(t, h.Store, artifactstore.PutRequest{ID: "log/stale", Producer: producer("run-1", 1)}, "current")
		stale := artifact.Ref{ID: ref.ID, Digest: artifact.NewDigest([]byte("previous"))}
		if _, err := h.Store.Get(ctx, stale); !errors.Is(err, artifact.ErrStaleRef) {
			t.Fatalf("旧摘要应返回 artifact.ErrStaleRef，实际 %v", err)
		}
		if _, err := h.Store.Lineage(ctx, stale); !errors.Is(err, artifact.ErrStaleRef) {
			t.Fatalf("旧摘要血缘应返回 artifact.ErrStaleRef，实际 %v", err)
		}
	})

	t.Run("TamperedContentIsRejectedBeforeRead", func(t *testing.T) {
		h := open(t)
		if h.Corrupt == nil {
			t.Fatal("Harness.Corrupt 为空：摘要校验的负向用例不可观测")
		}
		ref := mustPut(t, h.Store, artifactstore.PutRequest{ID: "log/tamper", Producer: producer("run-1", 1)}, "genuine")
		if err := h.Corrupt(ctx, ref); err != nil {
			t.Fatalf("篡改夹具失败：%v", err)
		}
		reader, err := h.Store.Get(ctx, ref)
		if err == nil {
			if reader != nil {
				reader.Close()
			}
			t.Fatal("被篡改的内容不应返回读取器")
		}
		if !errors.Is(err, artifact.ErrDigestMismatch) {
			t.Fatalf("被篡改内容应返回 artifact.ErrDigestMismatch，实际 %v", err)
		}
	})

	t.Run("StatManifestAndEvent", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{
			ID:       "report/stat",
			Meta:     artifactstore.Meta{Kind: "report", Title: "诊断报告", MIME: "text/markdown"},
			Producer: producer("run-2", 3),
		}
		ref := mustPut(t, h.Store, req, "# report\nbody")
		stat, err := h.Store.Stat(ctx, ref)
		if err != nil {
			t.Fatalf("Stat 失败：%v", err)
		}
		if stat.Ref != ref {
			t.Fatalf("Stat 引用 = %v，期望 %v", stat.Ref, ref)
		}
		if stat.Size != int64(len("# report\nbody")) {
			t.Fatalf("Stat 大小 = %d", stat.Size)
		}
		if len(stat.Manifest.Entries) != 1 || stat.Manifest.Entries[0].Path != "content" {
			t.Fatalf("清单条目 = %+v", stat.Manifest.Entries)
		}
		if !stat.Manifest.Entries[0].Digest.Equal(ref.Digest) {
			t.Fatal("清单条目摘要与引用不一致")
		}
		if err := stat.Manifest.Validate(); err != nil {
			t.Fatalf("清单总摘要非法：%v", err)
		}
		event, err := stat.Event(7)
		if err != nil {
			t.Fatalf("Event 失败：%v", err)
		}
		if event.ArtifactID != ref.ID || event.Digest != ref.Digest.String() || event.Seq != 7 {
			t.Fatalf("事件载荷 = %+v", event)
		}
		if event.Payload()["artifact_id"] != ref.ID {
			t.Fatal("事件 payload 缺 artifact_id")
		}
	})

	t.Run("LineageAndDerived", func(t *testing.T) {
		h := open(t)
		parent := mustPut(t, h.Store, artifactstore.PutRequest{
			ID: "plan/v1", Producer: producer("run-3", 1), Meta: artifactstore.Meta{Kind: "plan"},
		}, "plan")
		child := mustPut(t, h.Store, artifactstore.PutRequest{
			ID: "report/v1", Producer: producer("run-3", 1), Inputs: []artifact.Ref{parent},
		}, "report")

		lineage, err := h.Store.Lineage(ctx, child)
		if err != nil {
			t.Fatalf("Lineage 失败：%v", err)
		}
		if lineage.Producer.ExecutionID != "run-3" || lineage.Producer.AttemptID != 1 {
			t.Fatalf("血缘生产者 = %+v", lineage.Producer)
		}
		if len(lineage.Inputs) != 1 || lineage.Inputs[0] != parent {
			t.Fatalf("血缘输入 = %+v", lineage.Inputs)
		}

		derived, err := h.Store.Derived(ctx, parent)
		if err != nil {
			t.Fatalf("Derived 失败：%v", err)
		}
		if len(derived) != 1 || derived[0] != child {
			t.Fatalf("下游 = %+v", derived)
		}
		empty, err := h.Store.Derived(ctx, child)
		if err != nil {
			t.Fatalf("Derived 叶子失败：%v", err)
		}
		if len(empty) != 0 {
			t.Fatalf("叶子不应有下游：%+v", empty)
		}
	})

	t.Run("ListByProducer", func(t *testing.T) {
		h := open(t)
		p1 := producer("run-list", 1)
		a := mustPut(t, h.Store, artifactstore.PutRequest{ID: "list/b", Producer: p1}, "b")
		b := mustPut(t, h.Store, artifactstore.PutRequest{ID: "list/a", Producer: p1}, "a")
		mustPut(t, h.Store, artifactstore.PutRequest{ID: "list/c", Producer: producer("run-list", 2)}, "c")

		refs, err := h.Store.List(ctx, p1)
		if err != nil {
			t.Fatalf("List 失败：%v", err)
		}
		if len(refs) != 2 {
			t.Fatalf("List 数量 = %d（期望 2）", len(refs))
		}
		if refs[0] != b || refs[1] != a {
			t.Fatalf("List 未按 ID 排序：%+v", refs)
		}
	})

	t.Run("PutRequestValidation", func(t *testing.T) {
		h := open(t)
		cases := []struct {
			name string
			req  artifactstore.PutRequest
		}{
			{"空 ID", artifactstore.PutRequest{Producer: producer("run", 1)}},
			{"零生产者", artifactstore.PutRequest{ID: "x"}},
			{"重复输入", artifactstore.PutRequest{
				ID:       "dup-input",
				Producer: producer("run", 1),
				Inputs:   []artifact.Ref{artifact.NewRef("in", []byte("x")), artifact.NewRef("in", []byte("x"))},
			}},
			{"非法输入", artifactstore.PutRequest{
				ID:       "bad-input",
				Producer: producer("run", 1),
				Inputs:   []artifact.Ref{{ID: "in"}},
			}},
		}
		for _, tc := range cases {
			if _, err := h.Store.Put(ctx, tc.req, strings.NewReader("x")); err == nil {
				t.Fatalf("%s：应拒绝，实际通过", tc.name)
			}
		}
	})

	t.Run("ConcurrentIdempotentPut", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{ID: "log/concurrent-same", Producer: producer("run-c", 1)}
		refs, errs := concurrentPut(t, h.Store, req, 8, func(i int) string { return "same" })
		for i, err := range errs {
			if err != nil {
				t.Fatalf("第 %d 次应幂等成功：%v", i, err)
			}
		}
		for i := 1; i < len(refs); i++ {
			if refs[i] != refs[0] {
				t.Fatalf("并发同内容得到不同引用：%v vs %v", refs[0], refs[i])
			}
		}
	})

	t.Run("ConcurrentOverwriteHasSingleWinner", func(t *testing.T) {
		h := open(t)
		req := artifactstore.PutRequest{ID: "log/concurrent-diff", Producer: producer("run-c", 1)}
		_, errs := concurrentPut(t, h.Store, req, 8, func(i int) string { return fmt.Sprintf("content-%d", i) })
		wins, rejects := 0, 0
		for i, err := range errs {
			switch {
			case err == nil:
				wins++
			case errors.Is(err, artifactstore.ErrImmutable):
				rejects++
			default:
				t.Fatalf("第 %d 次失败原因不可判：%v", i, err)
			}
		}
		if wins != 1 || rejects != 7 {
			t.Fatalf("并发覆盖写胜者 = %d，拒绝 = %d（期望 1/7）", wins, rejects)
		}
	})
}

func producer(id string, attempt uint64) artifact.Producer {
	return artifact.Producer{ExecutionID: id, AttemptID: attempt}
}

func mustPut(t *testing.T, store artifactstore.Store, req artifactstore.PutRequest, content string) artifact.Ref {
	t.Helper()
	ref, err := store.Put(context.Background(), req, strings.NewReader(content))
	if err != nil {
		t.Fatalf("Put(%s) 失败：%v", req.ID, err)
	}
	return ref
}

func mustRead(t *testing.T, store artifactstore.Store, ref artifact.Ref) string {
	t.Helper()
	reader, err := store.Get(context.Background(), ref)
	if err != nil {
		t.Fatalf("Get(%s) 失败：%v", ref.ID, err)
	}
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("读取 %s 失败：%v", ref.ID, err)
	}
	return string(raw)
}

func mustReadEqual(t *testing.T, store artifactstore.Store, ref artifact.Ref, want string) {
	t.Helper()
	if got := mustRead(t, store, ref); got != want {
		t.Fatalf("内容 = %q，期望 %q", got, want)
	}
}

func concurrentPut(t *testing.T, store artifactstore.Store, req artifactstore.PutRequest, n int, content func(int) string) ([]artifact.Ref, []error) {
	t.Helper()
	refs := make([]artifact.Ref, n)
	errs := make([]error, n)
	ch := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		idx := i
		async.GoSafeWithErrChannel(ch, func() error {
			defer wg.Done()
			ref, err := store.Put(context.Background(), req, strings.NewReader(content(idx)))
			refs[idx], errs[idx] = ref, err
			return nil
		})
	}
	wg.Wait()
	for i := 0; i < n; i++ {
		if err := <-ch; err != nil {
			t.Fatalf("并发 Put 的 goroutine 崩溃：%v", err)
		}
	}
	return refs, errs
}
