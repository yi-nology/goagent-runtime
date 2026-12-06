package s3store

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/artifact"

	"github.com/yi-nology/goagent-runtime/artifactstore/artifactstoretest"
)

var prefixSeq atomic.Uint64

// TestContract 在真对象存储上跑共享契约套件。
//
// 需要显式提供真服务（minio 本地二进制 / S3 兼容端点）：未给
// GAK_ARTIFACT_S3_ENDPOINT 时显式 skip——对象存储的线上契约（条件创建 412、
// 分页列举、内容寻址）没有替身可证，伪造一个内存假服务只会测到假实现。
// 本地入口：`make artifact-s3-e2e`。
func TestContract(t *testing.T) {
	endpoint := os.Getenv("GAK_ARTIFACT_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("未设置 GAK_ARTIFACT_S3_ENDPOINT：对象存储契约套件需要真服务（make artifact-s3-e2e）")
	}
	opts := Options{
		Bucket:       envOr("GAK_ARTIFACT_S3_BUCKET", "gak-artifact-test"),
		Endpoint:     endpoint,
		Region:       envOr("GAK_ARTIFACT_S3_REGION", "us-east-1"),
		AccessKey:    envOr("GAK_ARTIFACT_S3_ACCESS_KEY", "minioadmin"),
		SecretKey:    envOr("GAK_ARTIFACT_S3_SECRET_KEY", "minioadmin"),
		UsePathStyle: true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := Open(ctx, opts)
	if err != nil {
		t.Fatalf("Open 失败：%v", err)
	}
	if _, err := store.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(opts.Bucket)}); err != nil {
		// 已存在是正常状态；其他错误（权限/端点）直接失败，不掩盖。
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "BucketAlreadyOwnedByYou" && apiErr.ErrorCode() != "BucketAlreadyExists") {
			t.Fatalf("创建测试桶失败：%v", err)
		}
	}

	artifactstoretest.Run(t, func(t *testing.T) artifactstoretest.Harness {
		// 每个子测试一个独立前缀（同一桶内互不干扰）。
		prefix := fmt.Sprintf("contract-%d-%d", os.Getpid(), prefixSeq.Add(1))
		scoped, err := New(store.client, opts.Bucket, prefix)
		if err != nil {
			t.Fatalf("New 失败：%v", err)
		}
		return artifactstoretest.Harness{
			Store: scoped,
			Corrupt: func(ctx context.Context, ref artifact.Ref) error {
				// 绕过 SPI：把内容寻址 blob 改成不同字节，验证 Get 的读前校验。
				_, err := scoped.client.PutObject(ctx, &s3.PutObjectInput{
					Bucket: aws.String(scoped.bucket),
					Key:    aws.String(scoped.blobKey(ref.Digest)),
					Body:   strings.NewReader("tampered"),
				})
				return err
			},
		}
	})
}

func TestOpenValidation(t *testing.T) {
	if _, err := Open(context.Background(), Options{}); err == nil {
		t.Fatal("空桶名应被拒绝")
	}
	if _, err := Open(context.Background(), Options{Bucket: "b", AccessKey: "only"}); err == nil {
		t.Fatal("不成对的静态凭据应被拒绝")
	}
	if _, err := New(nil, "b", ""); err == nil {
		t.Fatal("空客户端应被拒绝")
	}
}

func TestKeyLayout(t *testing.T) {
	store, err := New(new(s3.Client), "bucket", "/p/")
	if err != nil {
		t.Fatalf("New 失败：%v", err)
	}
	if got := store.metaKey("a/b"); got != "p/meta/"+hashID("a/b")+".json" {
		t.Fatalf("metaKey = %q", got)
	}
	digest := artifact.NewDigest([]byte("x"))
	if got := store.blobKey(digest); got != "p/blobs/"+digest.Value {
		t.Fatalf("blobKey = %q", got)
	}
	if hashID("x") != hashID("x") || hashID("x") == hashID("y") {
		t.Fatal("hashID 不稳定或撞车")
	}
}

func TestErrorClassification(t *testing.T) {
	if !isPreconditionFailed(&smithy.GenericAPIError{Code: "PreconditionFailed"}) {
		t.Fatal("PreconditionFailed 应识别为条件创建冲突")
	}
	if isPreconditionFailed(&smithy.GenericAPIError{Code: "AccessDenied"}) {
		t.Fatal("AccessDenied 不应识别为条件创建冲突")
	}
	if !isNotFound(&smithy.GenericAPIError{Code: "NoSuchKey"}) {
		t.Fatal("NoSuchKey 应识别为不存在")
	}
	if isNotFound(&smithy.GenericAPIError{Code: "InternalError"}) {
		t.Fatal("InternalError 不应识别为不存在")
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
