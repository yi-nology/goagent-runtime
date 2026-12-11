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
	root       string
	objects    string
	tombstones string
	tmp        string
	now        func() time.Time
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
		root:       abs,
		objects:    filepath.Join(abs, "objects"),
		tombstones: filepath.Join(abs, "tombstones"),
		tmp:        filepath.Join(abs, "tmp"),
		now:        time.Now,
	}
	for _, dir := range []string{s.objects, s.tombstones, s.tmp} {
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
	// 单遍 tee 摘要单源 encoding.Sha256Tee（oekit/pkg#723）。
	size, digestHex, copyErr := encoding.Sha256Tee(content, file)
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
		Digest: artifact.Digest{Algorithm: artifact.AlgorithmSHA256, Value: digestHex},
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
	// 读路径只要摘要不要副本 ⇒ 单遍流式摘要 tee 到 io.Discard（摘要原语单源
	// oekit/pkg/encoding.Sha256Tee，与落盘面同一份）——import 面收敛到 encoding
	// 一处，不再自背 crypto/sha256 + encoding/hex。
	_, actualHex, err := encoding.Sha256Tee(file, io.Discard)
	if err != nil {
		file.Close()
		return nil, errors.Wrap(err, "artifactstore/localfs: 校验内容")
	}
	actual := artifact.Digest{Algorithm: artifact.AlgorithmSHA256, Value: actualHex}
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

// ── 墓碑面（issue #181）─────────────────────────────────────────────────

// TombstoneInfo 墓碑回查视图（对账用）。
type TombstoneInfo struct {
	// Ref 墓碑对应的不可变引用。
	Ref artifact.Ref
	// Size 内容字节数（墓碑留的是登记信息，不是字节副本）。
	Size int64
	// Meta 登记时的元数据。
	Meta artifactstore.Meta
	// Producer 生产者身份。
	Producer artifact.Producer
	// Inputs 输入产物引用。
	Inputs []artifact.Ref
	// TombstonedAt 墓碑时刻。
	TombstonedAt time.Time
}

// Tombstone 墓碑化一个产物（artifactstore.Tombstoner）。
//
// 形态：登记信息（引用 + 摘要 + 生产者 + 输入 + 大小）搬进墓碑区并留下墓碑
// 标记；**内容字节被回收**（墓碑留的是「回查依据」，不是字节副本——要留字节
// 由宿主把内容搬进自己的归档桶）。
//
// ⇒ 墓碑化之后：Get / Stat 报 ErrNotFound（内容已回收，读面不假装还在）；
// TombstoneRecord 仍能回查登记信息（对账可查，不物理消失）。
//
// 幂等：同一产物重复墓碑化 ⇒ 墓碑覆盖写、内容删除幂等（第二次删不存在的
// 目录不算失败）。
func (s *Store) Tombstone(ctx context.Context, ref artifact.Ref) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rec, err := s.readRecord(ref.ID)
	if err != nil {
		return err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return err
	}
	dir := s.tombstoneDir(ref.ID)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return errors.Wrap(err, "artifactstore/localfs: 创建墓碑目录")
	}
	tomb := tombstoneRecord{
		record:       rec,
		TombstonedAt: s.now().UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(tomb)
	if err != nil {
		return errors.Wrap(err, "artifactstore/localfs: 编码墓碑")
	}
	if err := os.WriteFile(filepath.Join(dir, "tombstone.json"), raw, 0o640); err != nil {
		return errors.Wrap(err, "artifactstore/localfs: 写墓碑")
	}
	// 墓碑写成功**之后**才删对象目录（顺序反了会丢登记信息）。
	if err := os.RemoveAll(s.objectDir(ref.ID)); err != nil {
		return errors.Wrap(err, "artifactstore/localfs: 回收产物内容")
	}
	return nil
}

// TombstoneRecord 读回墓碑（对账可回查）。
//
// 没有墓碑 ⇒ ErrNotFound（读面不假装有）。
func (s *Store) TombstoneRecord(ctx context.Context, ref artifact.Ref) (TombstoneInfo, error) {
	if err := ref.Validate(); err != nil {
		return TombstoneInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return TombstoneInfo{}, err
	}
	raw, err := os.ReadFile(filepath.Join(s.tombstoneDir(ref.ID), "tombstone.json"))
	if err != nil {
		if os.IsNotExist(err) {
			return TombstoneInfo{}, errors.Wrapf(artifactstore.ErrNotFound,
				"artifactstore/localfs: 产物 %s 没有墓碑", ref.ID)
		}
		return TombstoneInfo{}, errors.Wrap(err, "artifactstore/localfs: 读墓碑")
	}
	var tomb tombstoneRecord
	if err := json.Unmarshal(raw, &tomb); err != nil {
		return TombstoneInfo{}, errors.Wrapf(err, "artifactstore/localfs: 墓碑损坏（%s）", ref.ID)
	}
	if !tomb.ref().Digest.Equal(ref.Digest) {
		return TombstoneInfo{}, errors.Wrapf(artifact.ErrStaleRef,
			"artifactstore/localfs: 产物 %s 的墓碑摘要与引用不符", ref.ID)
	}
	at, err := time.Parse(time.RFC3339Nano, tomb.TombstonedAt)
	if err != nil {
		return TombstoneInfo{}, errors.Wrap(err, "artifactstore/localfs: 解析墓碑时刻")
	}
	inputs := make([]artifact.Ref, 0, len(tomb.Inputs))
	for _, in := range tomb.Inputs {
		inputs = append(inputs, artifact.Ref{
			ID:     in.ID,
			Digest: artifact.Digest{Algorithm: in.Digest.Algorithm, Value: in.Digest.Value},
		})
	}
	return TombstoneInfo{
		Ref:          tomb.ref(),
		Size:         tomb.Size,
		Meta:         artifactstore.Meta{Kind: tomb.Meta.Kind, Title: tomb.Meta.Title, MIME: tomb.Meta.MIME},
		Producer:     artifact.Producer{ExecutionID: tomb.Producer.ExecutionID, AttemptID: tomb.Producer.AttemptID},
		Inputs:       inputs,
		TombstonedAt: at,
	}, nil
}

// tombstoneDir 墓碑目录（与 objects 同构：sha256(id) 分片，ID 不进路径）。
func (s *Store) tombstoneDir(id string) string {
	key := encoding.Sha256Hex([]byte(id))
	return filepath.Join(s.tombstones, key[:2], key)
}

// tombstoneRecord 墓碑文件形态（登记信息 + 墓碑时刻）。
type tombstoneRecord struct {
	record
	TombstonedAt string `json:"tombstoned_at"`
}

// 编译期锚点：本地适配器满足产物墓碑面。
var _ artifactstore.Tombstoner = (*Store)(nil)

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
