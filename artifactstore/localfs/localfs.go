// Package localfs —— 产物存储 SPI 的本地文件系统适配器（参考实现）。
//
// 生命周期: Experimental（v0.12.0 定级）。
//
// 布局（目录名由产物 ID 的 sha256 派生，ID 本身不进路径——ID 允许任意字符，
// 不能成为路径逃逸入口）：
//
//	<root>/objects/<sha256(id)[:2]>/<sha256(id)>/content
//	<root>/objects/<sha256(id)[:2]>/<sha256(id)>/meta.json
//
// 写入先落临时目录再原子改名；同名目标已存在时按「同摘要幂等 / 异摘要拒绝」
// 处理。单进程内的并发写靠原子改名定胜负，跨进程同样成立（同一个文件系统上
// rename 是原子的）。本适配器是**单机参考实现**：不做副本、不做对象存储语义。
package localfs

import (
	"context"
	"crypto/sha256" // 流式摘要（io.Copy 增量），非流式场景走 oekit/pkg/encoding.Sha256Hex
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/oekit/concurrency/retry"
	"github.com/oekit/pkg/encoding"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore"
)

// Store 本地文件系统产物存储。
type Store struct {
	root    string
	objects string
	tmp     string
	now     func() time.Time
}

// Open 打开/创建根目录下的产物存储。
func Open(root string) (*Store, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("artifactstore/localfs: 根目录为空")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, errors.Wrap(err, "artifactstore/localfs: 解析根目录")
	}
	s := &Store{
		root:    abs,
		objects: filepath.Join(abs, "objects"),
		tmp:     filepath.Join(abs, "tmp"),
		now:     time.Now,
	}
	for _, dir := range []string{s.objects, s.tmp} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, errors.Wrap(err, "artifactstore/localfs: 创建目录 "+dir)
		}
	}
	return s, nil
}

// Root 返回存储根目录（绝对路径）。
func (s *Store) Root() string { return s.root }

// ContentPath 返回产物内容的落盘路径（供校验/运维定位；不是契约面）。
func (s *Store) ContentPath(id string) string {
	return filepath.Join(s.objectDir(id), "content")
}

// Put 实现 artifactstore.Store。
func (s *Store) Put(ctx context.Context, req artifactstore.PutRequest, content io.Reader) (artifact.Ref, error) {
	if err := req.Validate(); err != nil {
		return artifact.Ref{}, err
	}
	if content == nil {
		return artifact.Ref{}, errors.New("artifactstore/localfs: 内容读取器为空")
	}
	if err := ctx.Err(); err != nil {
		return artifact.Ref{}, err
	}

	tmp, err := os.MkdirTemp(s.tmp, "put-*")
	if err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/localfs: 创建临时目录")
	}
	defer os.RemoveAll(tmp)

	file, err := os.OpenFile(filepath.Join(tmp, "content"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/localfs: 创建内容文件")
	}
	hasher := sha256.New()
	size, copyErr := io.Copy(io.MultiWriter(file, hasher), content)
	syncErr := file.Sync()
	closeErr := file.Close()
	if copyErr != nil {
		return artifact.Ref{}, errors.Wrap(copyErr, "artifactstore/localfs: 读取内容")
	}
	if syncErr != nil {
		return artifact.Ref{}, errors.Wrap(syncErr, "artifactstore/localfs: 同步内容")
	}
	if closeErr != nil {
		return artifact.Ref{}, errors.Wrap(closeErr, "artifactstore/localfs: 关闭内容文件")
	}
	if err := ctx.Err(); err != nil {
		return artifact.Ref{}, err
	}

	ref := artifact.Ref{
		ID:     req.ID,
		Digest: artifact.Digest{Algorithm: artifact.AlgorithmSHA256, Value: hex.EncodeToString(hasher.Sum(nil))},
	}
	lineage := artifact.Lineage{Artifact: ref, Producer: req.Producer, Inputs: req.Inputs}
	if err := lineage.Validate(); err != nil {
		return artifact.Ref{}, err
	}
	rec := record{
		ID:       req.ID,
		Digest:   digestJSON{Algorithm: ref.Digest.Algorithm, Value: ref.Digest.Value},
		Size:     size,
		Meta:     metaJSON{Kind: req.Meta.Kind, Title: req.Meta.Title, MIME: req.Meta.MIME},
		Producer: producerJSON{ExecutionID: req.Producer.ExecutionID, AttemptID: req.Producer.AttemptID},
		Inputs:   refsToJSON(req.Inputs),
		Created:  s.now().UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/localfs: 编码登记信息")
	}
	if err := os.WriteFile(filepath.Join(tmp, "meta.json"), raw, 0o640); err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/localfs: 写登记信息")
	}

	target := s.objectDir(req.ID)
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/localfs: 创建对象分片")
	}
	if err := os.Rename(tmp, target); err != nil {
		return s.resolveExistingWrite(ctx, req, ref, err)
	}
	return ref, nil
}

// resolveExistingWrite 目标已存在时按不可变语义裁决：
// 同内容 + 同生产者/输入 ⇒ 幂等；异内容 ⇒ ErrImmutable；登记信息不同 ⇒ 冲突。
func (s *Store) resolveExistingWrite(ctx context.Context, req artifactstore.PutRequest, ref artifact.Ref, renameErr error) (artifact.Ref, error) {
	// rename 失败说明目标已存在；极端并发下目标目录刚被改名、meta 尚不可见。
	// 委托 oekit/concurrency/retry.DoValue 兜住「刚改名」短暂窗口（ctx 取消即止），
	// 不掩盖真实 I/O 错误。
	existing, err := retry.DoValue(ctx, retry.Config{
		Attempts: 20,
		Delay:    5 * time.Millisecond,
		Retryable: func(rerr error) bool {
			return errors.Is(rerr, artifactstore.ErrNotFound)
		},
	}, func(_ int) (record, error) {
		return s.readRecord(req.ID)
	})
	if err != nil {
		if ctx.Err() != nil {
			return artifact.Ref{}, ctx.Err()
		}
		return artifact.Ref{}, errors.Wrap(renameErr, "artifactstore/localfs: 写入对象失败")
	}
	if !existing.ref().Digest.Equal(ref.Digest) {
		return artifact.Ref{}, errors.Wrapf(artifactstore.ErrImmutable,
			"artifactstore/localfs: 产物 %s 已登记摘要 %s，拒绝覆盖为 %s",
			req.ID, existing.ref().Digest, ref.Digest)
	}
	if !sameRegistration(existing, req) {
		return artifact.Ref{}, errors.Wrapf(artifactstore.ErrMetadataConflict,
			"artifactstore/localfs: 产物 %s 内容相同但生产者/输入登记不同", req.ID)
	}
	return existing.ref(), nil
}

func sameRegistration(rec record, req artifactstore.PutRequest) bool {
	if rec.Producer.ExecutionID != req.Producer.ExecutionID || rec.Producer.AttemptID != req.Producer.AttemptID {
		return false
	}
	if len(rec.Inputs) != len(req.Inputs) {
		return false
	}
	want := make(map[string]bool, len(req.Inputs))
	for _, in := range req.Inputs {
		want[in.ID+"@"+in.Digest.String()] = true
	}
	for _, in := range rec.Inputs {
		key := in.ID + "@" + in.Digest.Algorithm + ":" + in.Digest.Value
		if !want[key] {
			return false
		}
	}
	return true
}

// Get 实现 artifactstore.Store：先完整校验摘要，再把文件句柄交给调用方。
func (s *Store) Get(ctx context.Context, ref artifact.Ref) (io.ReadCloser, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rec, err := s.readRecord(ref.ID)
	if err != nil {
		return nil, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return nil, err
	}
	file, err := os.Open(filepath.Join(s.objectDir(ref.ID), "content"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, errors.Wrapf(artifactstore.ErrNotFound, "artifactstore/localfs: 产物 %s 内容缺失", ref.ID)
		}
		return nil, errors.Wrap(err, "artifactstore/localfs: 打开内容")
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		file.Close()
		return nil, errors.Wrap(err, "artifactstore/localfs: 校验内容")
	}
	actual := artifact.Digest{Algorithm: artifact.AlgorithmSHA256, Value: hex.EncodeToString(hasher.Sum(nil))}
	if !ref.Digest.Equal(actual) {
		file.Close()
		return nil, errors.Wrapf(artifact.ErrDigestMismatch,
			"artifactstore/localfs: 产物 %s 期望 %s，实际 %s（拒绝返回内容）", ref.ID, ref.Digest, actual)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		file.Close()
		return nil, errors.Wrap(err, "artifactstore/localfs: 回绕内容")
	}
	return file, nil
}

// Stat 实现 artifactstore.Store。
func (s *Store) Stat(ctx context.Context, ref artifact.Ref) (artifactstore.Stat, error) {
	if err := ctx.Err(); err != nil {
		return artifactstore.Stat{}, err
	}
	rec, err := s.readRecord(ref.ID)
	if err != nil {
		return artifactstore.Stat{}, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return artifactstore.Stat{}, err
	}
	manifest, err := artifact.NewManifest([]artifact.Entry{{
		Path:   "content",
		Digest: rec.ref().Digest,
		Size:   rec.Size,
		MIME:   rec.Meta.MIME,
	}})
	if err != nil {
		return artifactstore.Stat{}, errors.Wrap(err, "artifactstore/localfs: 构造清单")
	}
	return artifactstore.Stat{
		Ref:      rec.ref(),
		Meta:     artifactstore.Meta{Kind: rec.Meta.Kind, Title: rec.Meta.Title, MIME: rec.Meta.MIME},
		Size:     rec.Size,
		Manifest: manifest,
		Lineage:  rec.lineage(),
	}, nil
}

// List 实现 artifactstore.Store。
func (s *Store) List(ctx context.Context, producer artifact.Producer) ([]artifact.Ref, error) {
	if err := producer.Validate(); err != nil {
		return nil, err
	}
	recs, err := s.scan(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]artifact.Ref, 0, len(recs))
	for _, rec := range recs {
		if rec.Producer.ExecutionID == producer.ExecutionID && rec.Producer.AttemptID == producer.AttemptID {
			out = append(out, rec.ref())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Lineage 实现 artifactstore.Store。
func (s *Store) Lineage(ctx context.Context, ref artifact.Ref) (artifact.Lineage, error) {
	if err := ctx.Err(); err != nil {
		return artifact.Lineage{}, err
	}
	rec, err := s.readRecord(ref.ID)
	if err != nil {
		return artifact.Lineage{}, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return artifact.Lineage{}, err
	}
	return rec.lineage(), nil
}

// Derived 实现 artifactstore.Store：反查直接下游。
func (s *Store) Derived(ctx context.Context, input artifact.Ref) ([]artifact.Ref, error) {
	if err := input.Validate(); err != nil {
		return nil, err
	}
	recs, err := s.scan(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]artifact.Ref, 0)
	for _, rec := range recs {
		for _, in := range rec.Inputs {
			if in.ID == input.ID && in.Digest.Algorithm == input.Digest.Algorithm && in.Digest.Value == input.Digest.Value {
				out = append(out, rec.ref())
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// scan 遍历全部对象登记（本地参考实现的 O(n) 查询；生产适配器应自建索引）。
func (s *Store) scan(ctx context.Context) ([]record, error) {
	shards, err := os.ReadDir(s.objects)
	if err != nil {
		return nil, errors.Wrap(err, "artifactstore/localfs: 读取对象根")
	}
	var out []record
	for _, shard := range shards {
		if !shard.IsDir() {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(filepath.Join(s.objects, shard.Name()))
		if err != nil {
			return nil, errors.Wrap(err, "artifactstore/localfs: 读取对象分片")
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(s.objects, shard.Name(), entry.Name(), "meta.json"))
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, errors.Wrap(err, "artifactstore/localfs: 读取登记信息")
			}
			var rec record
			if err := json.Unmarshal(raw, &rec); err != nil {
				return nil, errors.Wrapf(err, "artifactstore/localfs: 登记信息损坏（%s）", entry.Name())
			}
			out = append(out, rec)
		}
	}
	return out, nil
}

func (s *Store) readRecord(id string) (record, error) {
	raw, err := os.ReadFile(filepath.Join(s.objectDir(id), "meta.json"))
	if err != nil {
		if os.IsNotExist(err) {
			return record{}, errors.Wrapf(artifactstore.ErrNotFound, "artifactstore/localfs: 产物 %s 不存在", id)
		}
		return record{}, errors.Wrap(err, "artifactstore/localfs: 读取登记信息")
	}
	var rec record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return record{}, errors.Wrapf(err, "artifactstore/localfs: 产物 %s 登记信息损坏", id)
	}
	if rec.ID != id {
		return record{}, errors.Newf("artifactstore/localfs: 登记信息 ID %q 与引用 %q 不一致", rec.ID, id)
	}
	return rec, nil
}

func (s *Store) objectDir(id string) string {
	key := encoding.Sha256Hex([]byte(id))
	return filepath.Join(s.objects, key[:2], key)
}

// ── 落盘记录（稳定 JSON 形状；不直接序列化 kernel 类型，避免字段名随上游漂移）──

type digestJSON struct {
	Algorithm string `json:"algorithm"`
	Value     string `json:"value"`
}

type refJSON struct {
	ID     string     `json:"id"`
	Digest digestJSON `json:"digest"`
}

type producerJSON struct {
	ExecutionID string `json:"execution_id"`
	AttemptID   uint64 `json:"attempt_id"`
}

type metaJSON struct {
	Kind  string `json:"kind,omitempty"`
	Title string `json:"title,omitempty"`
	MIME  string `json:"mime,omitempty"`
}

type record struct {
	ID       string       `json:"id"`
	Digest   digestJSON   `json:"digest"`
	Size     int64        `json:"size"`
	Meta     metaJSON     `json:"meta"`
	Producer producerJSON `json:"producer"`
	Inputs   []refJSON    `json:"inputs,omitempty"`
	Created  string       `json:"created"`
}

func (r record) ref() artifact.Ref {
	return artifact.Ref{ID: r.ID, Digest: artifact.Digest{Algorithm: r.Digest.Algorithm, Value: r.Digest.Value}}
}

func (r record) lineage() artifact.Lineage {
	inputs := make([]artifact.Ref, 0, len(r.Inputs))
	for _, in := range r.Inputs {
		inputs = append(inputs, artifact.Ref{ID: in.ID, Digest: artifact.Digest{Algorithm: in.Digest.Algorithm, Value: in.Digest.Value}})
	}
	return artifact.Lineage{
		Artifact: r.ref(),
		Producer: artifact.Producer{ExecutionID: r.Producer.ExecutionID, AttemptID: r.Producer.AttemptID},
		Inputs:   inputs,
	}
}

func refsToJSON(refs []artifact.Ref) []refJSON {
	if len(refs) == 0 {
		return nil
	}
	out := make([]refJSON, 0, len(refs))
	for _, ref := range refs {
		out = append(out, refJSON{
			ID:     ref.ID,
			Digest: digestJSON{Algorithm: ref.Digest.Algorithm, Value: ref.Digest.Value},
		})
	}
	return out
}

var _ artifactstore.Store = (*Store)(nil)
