package profile

import "github.com/oekit/pkg/errors"

// 错误哨兵（判定方按 errors.Is 认人）。
var (
	// ErrInvalidProfile Profile 声明不自洽（缺必填/字段冲突/未知版本）。
	ErrInvalidProfile = errors.New("profile: Profile 声明不合法")
	// ErrUnsupportedVersion 不认识 Profile 版本。
	ErrUnsupportedVersion = errors.New("profile: Profile 版本不受支持")
	// ErrCapabilityMismatch 执行体不满足能力/隔离/配额要求（明细见 runner.Verdict）。
	ErrCapabilityMismatch = errors.New("profile: 执行体不满足 Profile 要求")
	// ErrNoCredentialResolver 声明了凭证引用但没有凭证解析器。
	ErrNoCredentialResolver = errors.New("profile: 声明了凭证引用但没有凭证解析器")
	// ErrCredentialConflict 凭证解析出的环境变量键重复（不静默覆盖）。
	ErrCredentialConflict = errors.New("profile: 凭证解析出的环境变量键重复")
	// ErrNoSchemaResolver 声明了输出 schema 但没有 schema 解析器。
	ErrNoSchemaResolver = errors.New("profile: 声明了输出 schema 但没有 schema 解析器")
)
