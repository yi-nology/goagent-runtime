package profile

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/oekit/pkg/envx"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/agent/roundguard"
	"github.com/yi-nology/goagent-kernel/runner"

)

// Validator 输出契约校验器（宿主实现）。
type Validator interface {
	// Validate 校验一段终答内容；不合规返回错误。
	Validate(ctx context.Context, content []byte) error
}

// SchemaResolver 把 Profile 的 schema 引用解析成校验器（宿主实现）。
type SchemaResolver interface {
	Resolve(ctx context.Context, schemaRef string) (Validator, error)
}

// CredentialResolver 把凭证引用解析成环境变量项（K=V）。
//
// 解析值只进入 Settings.CredentialEnv 交给宿主，不写回 Profile、不进本包
// 错误文案。宿主应保证 resolver 的错误也不携带凭证明文。
type CredentialResolver interface {
	Resolve(ctx context.Context, ref CredentialRef) ([]string, error)
}

// Binding 一次 Profile 装配的输入：声明 + 执行体能力 + 实时可用量 + 两个
// 宿主解析器。
//
// 执行体选择（多候选择一）不在这里做——那是调度面（kernel runner.Select /
// 远程执行机匹配）的事；本结构只判「选定的执行体是否满足这份 Profile」。
type Binding struct {
	// Profile 声明。
	Profile Profile
	// Descriptor 选定执行体的能力声明。
	Descriptor runner.Descriptor
	// Available 选定执行体的当前可用量（runner.Match 的配额输入）。
	Available runner.Resources
	// Schemas 输出 schema 解析器（声明了 Output.SchemaRef 时必需）。
	Schemas SchemaResolver
	// Credentials 凭证解析器（声明了凭证引用时必需）。
	Credentials CredentialResolver
}

// Limits 无法由回合循环直接兑现、由宿主执行的预算项。
type Limits struct {
	// MaxDuration 墙钟上限（0 = 不要求；宿主在模型/工具边界执行）。
	MaxDuration time.Duration
	// MaxTokens Token 上限（0 = 不要求；宿主执行）。
	MaxTokens int64
}

// Settings 一份已解析、可直接喂给四种配置面的装配结果。
type Settings struct {
	// Profile 原始声明（深拷贝）。
	Profile Profile
	// Executor 选定执行体（深拷贝）。
	Executor runner.Descriptor
	// Workspace 工作区声明（宿主据此装配 workspace.Spec）。
	Workspace Workspace
	// Permissions 权限声明（宿主据此装配网络/文件系统策略）。
	Permissions Permissions
	// CredentialEnv 凭证解析出的环境变量项（只在此字段出现；含明文，
	// 仅用于注入执行环境，宿主不得落日志）。
	CredentialEnv []string
	// Budget 可直接落到 Runtime/Cluster/Remote/SessionOptions 的回合预算。
	Budget roundguard.Budget
	// Limits 宿主执行的墙钟/Token 上限。
	Limits Limits
	// Output 终答校验器（SchemaRef 为空时为 nil）。
	Output Validator
}

// Resolve 校验 Profile 与执行体能力，解析凭证与输出 schema。
//
// 能力匹配复用 kernel runner.Match：缺能力/隔离不足/配额不足/亲和冲突四类
// 原因原样带回（ErrCapabilityMismatch 包装）。凭证/schema 解析失败即拒绝。
func (b Binding) Resolve(ctx context.Context) (Settings, error) {
	p := b.Profile
	if err := p.Validate(); err != nil {
		return Settings{}, err
	}
	requirements := runner.Requirements{
		Capabilities: slices.Clone(p.Capabilities.Required),
		MinIsolation: p.Executor.MinIsolation,
		Commands:     slices.Clone(p.Capabilities.Commands),
	}
	verdict, err := runner.Match(b.Descriptor, requirements, b.Available)
	if err != nil {
		return Settings{}, errors.Wrap(err, "profile: 执行体能力匹配失败")
	}
	if !verdict.OK {
		parts := make([]string, 0, len(verdict.Mismatches))
		for _, m := range verdict.Mismatches {
			parts = append(parts, string(m.Kind)+": "+m.Detail)
		}
		return Settings{}, errors.Wrap(ErrCapabilityMismatch,
			"profile: 执行体 "+b.Descriptor.ID+" 不满足要求（"+strings.Join(parts, "; ")+"）")
	}

	env, err := resolveCredentials(ctx, p.Credentials, b.Credentials)
	if err != nil {
		return Settings{}, err
	}
	var output Validator
	if p.Output.SchemaRef != "" {
		if b.Schemas == nil {
			return Settings{}, ErrNoSchemaResolver
		}
		output, err = b.Schemas.Resolve(ctx, p.Output.SchemaRef)
		if err != nil {
			return Settings{}, errors.Wrap(err, fmt.Sprintf(
				"profile: 输出 schema %q 解析失败", p.Output.SchemaRef))
		}
		if output == nil {
			return Settings{}, errors.Wrap(ErrNoSchemaResolver, fmt.Sprintf(
				"profile: 输出 schema %q 解析出空校验器", p.Output.SchemaRef))
		}
	}
	budget := roundguard.Budget{
		MaxRounds:    p.Budget.MaxRounds,
		MaxToolCalls: p.Budget.MaxToolCalls,
	}
	if err := budget.Validate(); err != nil {
		return Settings{}, errors.Wrap(err, "profile: 回合预算不合法")
	}
	var maxDuration time.Duration
	if p.Budget.MaxDuration != "" {
		maxDuration, err = time.ParseDuration(p.Budget.MaxDuration)
		if err != nil {
			return Settings{}, errors.Wrap(ErrInvalidProfile, "profile: MaxDuration 不合法")
		}
	}
	desc := b.Descriptor
	desc.Capabilities = slices.Clone(desc.Capabilities)
	desc.Regions = slices.Clone(desc.Regions)
	desc.Workspaces = slices.Clone(desc.Workspaces)
	return Settings{
		Profile:       cloneProfile(p),
		Executor:      desc,
		Workspace:     cloneWorkspace(p.Workspace),
		Permissions:   clonePermissions(p.Permissions),
		CredentialEnv: slices.Clone(env),
		Budget:        budget,
		Limits:        Limits{MaxDuration: maxDuration, MaxTokens: p.Budget.MaxTokens},
		Output:        output,
	}, nil
}

// ValidateOutput 校验终答内容；没有声明 Output 时通过。
func (s Settings) ValidateOutput(ctx context.Context, content string) error {
	if s.Output == nil {
		return nil
	}
	if err := s.Output.Validate(ctx, []byte(content)); err != nil {
		return errors.Wrap(err, "profile: 输出不符合契约")
	}
	return nil
}

// OutputValidator 返回可直接放进 agentloop/runtime/cluster Config 的回调；
// 没有声明 Output 时返回 nil（= 不校验）。
func (s Settings) OutputValidator() func(ctx context.Context, content string) error {
	if s.Output == nil {
		return nil
	}
	return func(ctx context.Context, content string) error {
		return s.ValidateOutput(ctx, content)
	}
}

// resolveCredentials 解析全部凭证引用并按环境变量键去重（错误不携带值）。
// 清单纪律单源 envx（oekit/pkg#722：逐条 K=V 校验 + 键冲突即拒不静默覆盖 +
// 确定性排序）；哨兵映射回本包（冲突 ⇒ ErrCredentialConflict，形态 ⇒
// ErrInvalidProfile）。
func resolveCredentials(ctx context.Context, refs []CredentialRef, resolver CredentialResolver) ([]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if resolver == nil {
		return nil, ErrNoCredentialResolver
	}
	var out []string
	for _, ref := range refs {
		entries, err := resolver.Resolve(ctx, ref)
		if err != nil {
			return nil, errors.Wrap(err, fmt.Sprintf(
				"profile: 凭证 %q 解析失败", ref.Ref))
		}
		merged, err := envx.MergeKVNoOverride(out, entries)
		if err != nil {
			if errors.Is(err, envx.ErrDuplicateKey) {
				return nil, errors.Wrap(ErrCredentialConflict, fmt.Sprintf(
					"profile: 凭证 %q: %s", ref.Ref, err.Error()))
			}
			return nil, errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 凭证 %q: %s", ref.Ref, err.Error()))
		}
		out = merged
	}
	return out, nil
}

// cloneProfile 深拷贝声明中的切片。
func cloneProfile(p Profile) Profile {
	p.Workspace = cloneWorkspace(p.Workspace)
	p.Permissions = clonePermissions(p.Permissions)
	p.Credentials = slices.Clone(p.Credentials)
	p.Capabilities.Required = slices.Clone(p.Capabilities.Required)
	p.Capabilities.Optional = slices.Clone(p.Capabilities.Optional)
	p.Capabilities.Commands = slices.Clone(p.Capabilities.Commands)
	return p
}

func cloneWorkspace(w Workspace) Workspace {
	w.Writable = slices.Clone(w.Writable)
	w.ReadOnly = slices.Clone(w.ReadOnly)
	return w
}

func clonePermissions(p Permissions) Permissions {
	p.Rules = slices.Clone(p.Rules)
	return p
}
