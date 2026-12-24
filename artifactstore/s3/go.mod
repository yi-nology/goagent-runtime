module github.com/yi-nology/goagent-runtime/artifactstore/s3

// 嵌套模块：对象存储 SDK 边只出现在这里，主 module 的「零对象存储 SDK」
// 声明面不变（与 bridge/ 的 LLM SDK 边是同一条纪律）。
//
// 发版顺序：runtime v0.12.0 先发（artifactstore SPI），本模块随后以
// artifactstore/s3/v0.1.0 发（嵌套模块 tag 带子目录前缀）。
go 1.27.5

require (
	github.com/aws/aws-sdk-go-v2 v1.51.1
	github.com/aws/aws-sdk-go-v2/config v1.34.2
	github.com/aws/aws-sdk-go-v2/credentials v1.22.2
	github.com/aws/aws-sdk-go-v2/service/s3 v1.119.2
	github.com/aws/smithy-go v1.31.2
	github.com/oekit/pkg v0.90.0
	github.com/yi-nology/goagent-kernel v0.101.0
	github.com/yi-nology/goagent-runtime v0.21.2
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.8.1 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.20.16 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.19 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.19 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.19 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.31 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.20 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.19 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.21.1 // indirect
	github.com/aws/aws-sdk-go-v2/service/signin v1.16.2 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.41.2 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.46.2 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.57.2 // indirect
	github.com/oekit/concurrency v0.55.0 // indirect
)
