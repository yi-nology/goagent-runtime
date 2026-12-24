// Package s3store —— 产物存储 SPI 的对象存储适配器（S3 / MinIO）。
//
// 生命周期: Experimental（artifactstore/s3 v0.1.0 定级）。
//
// 这是**嵌套模块**：对象存储 SDK 边只出现在这里，主 module 的
// 「零对象存储 SDK」声明面不变（与 bridge/ 的 LLM SDK 边同一条纪律）。
//
// # 布局
//
//	<prefix>/blobs/<sha256>         内容（内容寻址：同一摘要只存一份）
//	<prefix>/meta/<sha256(id)>.json 产物引用 + 元数据 + 血缘（身份闸）
//
// # 不可变的实现方式
//
// 内容先写内容寻址的 blob（同摘要重复写是幂等重放），再以
// `If-None-Match: *` **条件创建** meta 对象：
//
//   - meta 创建成功 ⇒ 本次是唯一赢家；
//   - 412 Precondition Failed ⇒ meta 已存在，读出后裁决：
//     同摘要 + 同生产者/输入 ⇒ 幂等；异摘要 ⇒ ErrImmutable；
//     同摘要但登记不同 ⇒ ErrMetadataConflict。
//
// 条件创建把「同一 ID 只能有一个摘要」交给服务端原子判定，不依赖
// 「先读后写」的客户端窗口（那个窗口在并发下必然漏）。内容寻址让 blob
// 的覆盖写只可能是同一份内容（重复写幂等）。
//
// 冲突/失败可能留下未引用的 blob（先写 blob 后建 meta）；清理由宿主
// 策略驱动（本包不做 GC）。
package s3store

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/oekit/pkg/encoding"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore"
)

// Options 打开对象存储适配器的参数。
type Options struct {
	// Bucket 桶名（必填）。
	Bucket string
	// Prefix 对象键前缀（可空；末尾斜杠可省略）。
	Prefix string
	// Region 区域（MinIO 可任意非空值）。
	Region string
	// Endpoint 自定义端点（MinIO/本地兼容服务；空表示 AWS 默认）。
	Endpoint string
	// AccessKey / SecretKey 静态凭据（都为空时走 SDK 默认链：环境变量/角色）。
	AccessKey string
	SecretKey string
	// UsePathStyle 兼容 MinIO 等路径风格端点。
	UsePathStyle bool
}

// Store 对象存储产物存储。
type Store struct {
	client *s3.Client
	bucket string
	prefix string
}

// Open 按 Options 构造 SDK 客户端并打开适配器。
func Open(ctx context.Context, opts Options) (*Store, error) {
	if strings.TrimSpace(opts.Bucket) == "" {
		return nil, errors.New("artifactstore/s3: 桶名为空")
	}
	region := opts.Region
	if region == "" {
		region = "us-east-1"
	}
	var loadOpts []func(*config.LoadOptions) error
	loadOpts = append(loadOpts, config.WithRegion(region))
	if opts.AccessKey != "" || opts.SecretKey != "" {
		if opts.AccessKey == "" || opts.SecretKey == "" {
			return nil, errors.New("artifactstore/s3: 静态凭据必须成对给出")
		}
		loadOpts = append(loadOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(opts.AccessKey, opts.SecretKey, "")))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, errors.Wrap(err, "artifactstore/s3: 加载 SDK 配置")
	}
	if opts.Endpoint != "" {
		cfg.BaseEndpoint = aws.String(opts.Endpoint)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = opts.UsePathStyle
	})
	return New(client, opts.Bucket, opts.Prefix)
}

// New 用已配置的客户端构造适配器（便于宿主复用连接池/中间件）。
func New(client *s3.Client, bucket, prefix string) (*Store, error) {
	if client == nil {
		return nil, errors.New("artifactstore/s3: SDK 客户端为空")
	}
	if strings.TrimSpace(bucket) == "" {
		return nil, errors.New("artifactstore/s3: 桶名为空")
	}
	return &Store{client: client, bucket: bucket, prefix: strings.Trim(strings.TrimSpace(prefix), "/")}, nil
}

// Put 实现 artifactstore.Store。
func (s *Store) Put(ctx context.Context, req artifactstore.PutRequest, content io.Reader) (artifact.Ref, error) {
	if err := req.Validate(); err != nil {
		return artifact.Ref{}, err
	}
	if content == nil {
		return artifact.Ref{}, errors.New("artifactstore/s3: 内容读取器为空")
	}
	if err := ctx.Err(); err != nil {
		return artifact.Ref{}, err
	}

	file, size, digest, err := s.stage(ctx, content)
	if err != nil {
		return artifact.Ref{}, err
	}
	defer func() {
		file.Close()
		os.Remove(file.Name())
	}()
	ref := artifact.Ref{ID: req.ID, Digest: digest}
	lineage := artifact.Lineage{Artifact: ref, Producer: req.Producer, Inputs: req.Inputs}
	if err := lineage.Validate(); err != nil {
		return artifact.Ref{}, err
	}

	// 1) 内容寻址 blob：同摘要重复写是幂等重放；条件创建避免无谓重写。
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/s3: 回绕内容")
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.blobKey(digest)),
		Body:          file,
		ContentLength: aws.Int64(size),
		IfNoneMatch:   aws.String("*"),
	})
	if err != nil && !isPreconditionFailed(err) {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/s3: 写入内容")
	}

	// 2) 身份闸：条件创建 meta；412 时读出既有登记裁决。
	rec := record{
		ID:       req.ID,
		Digest:   digestJSON{Algorithm: digest.Algorithm, Value: digest.Value},
		Size:     size,
		Meta:     metaJSON{Kind: req.Meta.Kind, Title: req.Meta.Title, MIME: req.Meta.MIME},
		Producer: producerJSON{ExecutionID: req.Producer.ExecutionID, AttemptID: req.Producer.AttemptID},
		Inputs:   refsToJSON(req.Inputs),
		Created:  time.Now().UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/s3: 编码登记信息")
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.metaKey(req.ID)),
		Body:          strings.NewReader(string(raw)),
		ContentLength: aws.Int64(int64(len(raw))),
		IfNoneMatch:   aws.String("*"),
	})
	if err == nil {
		return ref, nil
	}
	if !isPreconditionFailed(err) {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/s3: 写入登记信息")
	}
	existing, rerr := s.readRecord(ctx, req.ID)
	if rerr != nil {
		return artifact.Ref{}, errors.Wrap(err, "artifactstore/s3: 条件创建失败后读取既有登记")
	}
	if !existing.ref().Digest.Equal(ref.Digest) {
		return artifact.Ref{}, errors.Wrapf(artifactstore.ErrImmutable,
			"artifactstore/s3: 产物 %s 已登记摘要 %s，拒绝覆盖为 %s",
			req.ID, existing.ref().Digest, ref.Digest)
	}
	if !sameRegistration(existing, req) {
		return artifact.Ref{}, errors.Wrapf(artifactstore.ErrMetadataConflict,
			"artifactstore/s3: 产物 %s 内容相同但生产者/输入登记不同", req.ID)
	}
	return existing.ref(), nil
}

func (s *Store) stage(ctx context.Context, content io.Reader) (*os.File, int64, artifact.Digest, error) {
	file, err := os.CreateTemp("", "artifact-s3-*")
	if err != nil {
		return nil, 0, artifact.Digest{}, errors.Wrap(err, "artifactstore/s3: 创建暂存文件")
	}
	// 单遍 tee 摘要单源 encoding.Sha256Tee（oekit/pkg#723）。
	size, digestHex, copyErr := encoding.Sha256Tee(content, file)
	if copyErr != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, 0, artifact.Digest{}, errors.Wrap(copyErr, "artifactstore/s3: 读取内容")
	}
	if err := ctx.Err(); err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, 0, artifact.Digest{}, err
	}
	return file, size, artifact.Digest{
		Algorithm: artifact.AlgorithmSHA256,
		Value:     digestHex,
	}, nil
}

// Get 实现 artifactstore.Store：流式落到暂存文件并完整校验摘要后才返回。
func (s *Store) Get(ctx context.Context, ref artifact.Ref) (io.ReadCloser, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	rec, err := s.readRecord(ctx, ref.ID)
	if err != nil {
		return nil, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return nil, err
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.blobKey(rec.ref().Digest)),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, errors.Wrapf(artifactstore.ErrNotFound, "artifactstore/s3: 产物 %s 内容缺失", ref.ID)
		}
		return nil, errors.Wrap(err, "artifactstore/s3: 读取内容")
	}
	defer out.Body.Close()

	file, err := os.CreateTemp("", "artifact-s3-get-*")
	if err != nil {
		return nil, errors.Wrap(err, "artifactstore/s3: 创建校验暂存文件")
	}
	// 下载方向同样单遍 tee 摘要（oekit/pkg#723）。
	_, digestHex, err := encoding.Sha256Tee(out.Body, file)
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, errors.Wrap(err, "artifactstore/s3: 校验内容")
	}
	actual := artifact.Digest{Algorithm: artifact.AlgorithmSHA256, Value: digestHex}
	if !ref.Digest.Equal(actual) {
		file.Close()
		os.Remove(file.Name())
		return nil, errors.Wrapf(artifact.ErrDigestMismatch,
			"artifactstore/s3: 产物 %s 期望 %s，实际 %s（拒绝返回内容）", ref.ID, ref.Digest, actual)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, errors.Wrap(err, "artifactstore/s3: 回绕内容")
	}
	return &tempReadCloser{File: file}, nil
}

// Stat 实现 artifactstore.Store。
func (s *Store) Stat(ctx context.Context, ref artifact.Ref) (artifactstore.Stat, error) {
	rec, err := s.readRecord(ctx, ref.ID)
	if err != nil {
		return artifactstore.Stat{}, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return artifactstore.Stat{}, err
	}
	return buildStat(rec)
}

// Lineage 实现 artifactstore.Store。
func (s *Store) Lineage(ctx context.Context, ref artifact.Ref) (artifact.Lineage, error) {
	rec, err := s.readRecord(ctx, ref.ID)
	if err != nil {
		return artifact.Lineage{}, err
	}
	if err := artifact.CheckCurrent(rec.ref(), ref); err != nil {
		return artifact.Lineage{}, err
	}
	return rec.lineage(), nil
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

// Derived 实现 artifactstore.Store。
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

func buildStat(rec record) (artifactstore.Stat, error) {
	manifest, err := artifact.NewManifest([]artifact.Entry{{
		Path:   "content",
		Digest: rec.ref().Digest,
		Size:   rec.Size,
		MIME:   rec.Meta.MIME,
	}})
	if err != nil {
		return artifactstore.Stat{}, errors.Wrap(err, "artifactstore/s3: 构造清单")
	}
	return artifactstore.Stat{
		Ref:      rec.ref(),
		Meta:     artifactstore.Meta{Kind: rec.Meta.Kind, Title: rec.Meta.Title, MIME: rec.Meta.MIME},
		Size:     rec.Size,
		Manifest: manifest,
		Lineage:  rec.lineage(),
	}, nil
}

func (s *Store) scan(ctx context.Context) ([]record, error) {
	prefix := s.prefix + "/meta/"
	paginator := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	})
	var out []record
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "artifactstore/s3: 列举登记对象")
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			if !strings.HasSuffix(key, ".json") {
				continue
			}
			rec, err := s.readRecordByKey(ctx, key)
			if err != nil {
				return nil, err
			}
			out = append(out, rec)
		}
	}
	return out, nil
}

func (s *Store) readRecord(ctx context.Context, id string) (record, error) {
	rec, err := s.readRecordByKey(ctx, s.metaKey(id))
	if err != nil {
		if errors.Is(err, artifactstore.ErrNotFound) {
			return record{}, errors.Wrapf(artifactstore.ErrNotFound, "artifactstore/s3: 产物 %s 不存在", id)
		}
		return record{}, err
	}
	if rec.ID != id {
		return record{}, errors.Newf("artifactstore/s3: 登记信息 ID %q 与引用 %q 不一致", rec.ID, id)
	}
	return rec, nil
}

func (s *Store) readRecordByKey(ctx context.Context, key string) (record, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return record{}, artifactstore.ErrNotFound
		}
		return record{}, errors.Wrap(err, "artifactstore/s3: 读取登记信息")
	}
	defer out.Body.Close()
	// 登记信息是本仓自写的小 JSON（meta/*.json）：读体封顶 1 MiB，超限即按
	// 登记损坏处理，不拿半截当完整报文（audit 2026-12-24 有界读收编——
	// pkg httpjson.DecodeJSON 只收 *http.Response，S3 SDK 是 io.Reader，
	// 此处用 stdlib LimitReader 表达同一口径）。
	const maxMetaBytes = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(out.Body, maxMetaBytes+1))
	if err != nil {
		return record{}, errors.Wrap(err, "artifactstore/s3: 读取登记信息内容")
	}
	if len(raw) > maxMetaBytes {
		return record{}, errors.Newf("artifactstore/s3: 登记信息超过 %d 字节上限（key=%s）——按损坏处理", maxMetaBytes, key)
	}
	var rec record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return record{}, errors.Wrapf(err, "artifactstore/s3: 登记信息损坏（%s）", key)
	}
	return rec, nil
}

func (s *Store) metaKey(id string) string {
	return s.prefix + "/meta/" + hashID(id) + ".json"
}

func (s *Store) blobKey(digest artifact.Digest) string {
	return s.prefix + "/blobs/" + digest.Value
}

func hashID(id string) string {
	return encoding.Sha256Hex([]byte(id))
}

func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "PreconditionFailed", "412":
			return true
		}
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode() == http.StatusPreconditionFailed
	}
	return false
}

func isNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "404":
			return true
		}
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode() == http.StatusNotFound
	}
	return false
}

type tempReadCloser struct {
	*os.File
}

func (t *tempReadCloser) Close() error {
	err := t.File.Close()
	os.Remove(t.File.Name())
	return err
}

var _ artifactstore.Store = (*Store)(nil)
