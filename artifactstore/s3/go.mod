module github.com/yi-nology/goagent-runtime/artifactstore/s3

// 嵌套模块：对象存储 SDK 边只出现在这里，主 module 的「零对象存储 SDK」
// 声明面不变（与 bridge/ 的 LLM SDK 边是同一条纪律）。
//
// 发版顺序：runtime v0.12.0 先发（artifactstore SPI），本模块随后以
// artifactstore/s3/v0.1.0 发（嵌套模块 tag 带子目录前缀）。
go 1.27.4

require (
	github.com/aws/aws-sdk-go-v2 v1.49.0
	github.com/aws/aws-sdk-go-v2/config v1.33.26
	github.com/aws/aws-sdk-go-v2/credentials v1.21.7
	github.com/aws/aws-sdk-go-v2/service/s3 v1.117.1
	github.com/aws/smithy-go v1.28.11
	github.com/oekit/pkg v0.74.1
	github.com/yi-nology/goagent-kernel v0.88.0
	github.com/yi-nology/goagent-runtime v0.12.0
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.7.29 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.20.12 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.15 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.15 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.27 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.16 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.20.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/signin v1.14.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.39.8 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.44.8 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.54.0 // indirect
	github.com/oekit/concurrency v0.44.1 // indirect
)
