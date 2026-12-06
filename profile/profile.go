package profile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/controlplane"
	"github.com/yi-nology/goagent-kernel/delegate"
	"github.com/yi-nology/goagent-kernel/worktree"

	"github.com/yi-nology/goagent-runtime/workspace"
)

// supportedVersions Profile 结构版本词表（只增不改语义；未知版本拒收）。
var supportedVersions = []int{1}

// SupportedVersions 返回支持的 Profile 版本（副本）。
func SupportedVersions() []int { return slices.Clone(supportedVersions) }

// ExecutorType 执行体类型。
type ExecutorType string

const (
	// ExecutorNative 原生回合循环（本仓 agentloop）。
	ExecutorNative ExecutorType = "native"
	// ExecutorExternalHarness 外部 Coding Harness（kernel delegate.Executor）。
	ExecutorExternalHarness ExecutorType = "external-harness"
	// ExecutorPipeline 定步流程执行器（本仓 workflow）。
	ExecutorPipeline ExecutorType = "pipeline"
)

// Valid 判执行体类型是否在词表内。
func (e ExecutorType) Valid() bool {
	return e == ExecutorNative || e == ExecutorExternalHarness || e == ExecutorPipeline
}

// Access 文件系统访问档（工作区声明与权限声明共用）。
type Access string

const (
	// AccessReadOnly 只读。
	AccessReadOnly Access = "read-only"
	// AccessReadWrite 可读写。
	AccessReadWrite Access = "read-write"
)

// Valid 判访问档是否在词表内。
func (a Access) Valid() bool { return a == AccessReadOnly || a == AccessReadWrite }

// NetworkMode 网络权限档。
type NetworkMode string

const (
	// NetworkNone 禁网。
	NetworkNone NetworkMode = "none"
	// NetworkAllowlist 只允许白名单目标（必须给 Rules）。
	NetworkAllowlist NetworkMode = "allowlist"
	// NetworkUnrestricted 不限制。
	NetworkUnrestricted NetworkMode = "unrestricted"
)

// Valid 判网络档是否在词表内。
func (n NetworkMode) Valid() bool {
	return n == NetworkNone || n == NetworkAllowlist || n == NetworkUnrestricted
}

// Executor 执行体声明。
type Executor struct {
	// Type 执行体类型。
	Type ExecutorType `json:"type"`
	// Provider 执行体供应方（宿主词形：codex / claude-code / 流水线名…）。
	// 非 native 类型必填；native 可空（本仓循环）。
	Provider string `json:"provider,omitempty"`
	// Model 模型别名（宿主词形；空 = 宿主默认）。
	Model string `json:"model,omitempty"`
	// MinIsolation 隔离下限（零值 = 不设下限）。匹配复用 kernel backend.Isolation。
	MinIsolation backend.Isolation `json:"min_isolation,omitempty"`
}

// Workspace 工作区声明（角色需要什么作用域/访问档/后端）。
type Workspace struct {
	// Scope 作用域（复用 workspace.Scope 词表）。
	Scope workspace.Scope `json:"scope"`
	// Access 访问档。
	Access Access `json:"access"`
	// Backend 期望的后端（宿主词形；空 = 宿主选）。
	Backend string `json:"backend,omitempty"`
	// Writable 可写区声明（worktree 相对路径词表）。
	Writable []string `json:"writable,omitempty"`
	// ReadOnly 只读区声明。
	ReadOnly []string `json:"read_only,omitempty"`
}

// Permissions 权限声明。
type Permissions struct {
	// Network 网络档。
	Network NetworkMode `json:"network"`
	// Rules 网络白名单目标（仅 allowlist 允许且必须非空）。
	Rules []string `json:"rules,omitempty"`
	// Filesystem 文件系统访问档（必须与 Workspace.Access 一致）。
	Filesystem Access `json:"filesystem"`
}

// CredentialRef 凭证引用：只引用，不内联。
type CredentialRef struct {
	// Ref 宿主凭证系统中的标识。
	Ref string `json:"ref"`
}

// Budget 预算声明。
//
// MaxRounds/MaxToolCalls 可直接落到 roundguard.Budget；MaxDuration/MaxTokens
// 没有对应运行时判据（宿主在模型/工具边界自行执行），Settings 原样携带，
// 不假装本仓能兜住。
type Budget struct {
	// MaxDuration 墙钟上限（time.ParseDuration 语法，如 "600s"；空 = 不要求）。
	MaxDuration string `json:"max_duration,omitempty"`
	// MaxTokens Token 上限（0 = 不要求；宿主执行）。
	MaxTokens int64 `json:"max_tokens,omitempty"`
	// MaxRounds 回合数上限（0 = 不限）。
	MaxRounds int `json:"max_rounds,omitempty"`
	// MaxToolCalls 工具调用总数上限（0 = 不限）。
	MaxToolCalls int `json:"max_tool_calls,omitempty"`
}

// Output 输出契约。
type Output struct {
	// SchemaRef 输出 schema 引用（宿主 schema 系统中的标识；空 = 不要求）。
	SchemaRef string `json:"schema_ref,omitempty"`
}

// Capabilities 能力要求。
type Capabilities struct {
	// Required 必需能力（delegate.Capability 开放词表）。
	Required []delegate.Capability `json:"required,omitempty"`
	// Optional 可选能力（声明意图，不参与匹配拒绝）。
	Optional []delegate.Capability `json:"optional,omitempty"`
	// Commands 必需的控制指令（K-02 词表；执行体不支持即缺能力）。
	Commands []controlplane.CommandType `json:"commands,omitempty"`
}

// Profile 一份 Agent 执行配置声明。
type Profile struct {
	// ID Profile 标识（角色/用途词形，必填）。
	ID string `json:"id"`
	// Version 结构版本（当前只支持 1）。
	Version int `json:"version"`
	// Executor 执行体声明。
	Executor Executor `json:"executor"`
	// Workspace 工作区声明。
	Workspace Workspace `json:"workspace"`
	// Permissions 权限声明。
	Permissions Permissions `json:"permissions"`
	// Credentials 凭证引用（不内联）。
	Credentials []CredentialRef `json:"credentials,omitempty"`
	// Budget 预算声明。
	Budget Budget `json:"budget,omitempty"`
	// Output 输出契约。
	Output Output `json:"output,omitempty"`
	// Capabilities 能力要求。
	Capabilities Capabilities `json:"capabilities,omitempty"`
}

// Validate 判 Profile 是否自洽（不满足即报错，不静默补全）。
func (p Profile) Validate() error {
	if err := checkName("Profile ID", p.ID); err != nil {
		return err
	}
	if !slices.Contains(supportedVersions, p.Version) {
		return errors.Wrap(ErrUnsupportedVersion, fmt.Sprintf(
			"profile: 版本 %d 不受支持（支持 %v）", p.Version, SupportedVersions()))
	}
	if !p.Executor.Type.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 执行体类型 %q 不在词表内（native/external-harness/pipeline）", p.Executor.Type))
	}
	if p.Executor.Type != ExecutorNative {
		if err := checkName("执行体 Provider", p.Executor.Provider); err != nil {
			return err
		}
	}
	if p.Executor.Provider != "" {
		if err := checkName("执行体 Provider", p.Executor.Provider); err != nil {
			return err
		}
	}
	if p.Executor.Model != "" {
		if err := checkName("执行体 Model", p.Executor.Model); err != nil {
			return err
		}
	}
	if !p.Executor.MinIsolation.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 隔离下限 %d 越界（none/process/container/vm）", uint8(p.Executor.MinIsolation)))
	}
	if err := p.validateWorkspace(); err != nil {
		return err
	}
	if err := p.validatePermissions(); err != nil {
		return err
	}
	if err := p.validateBudget(); err != nil {
		return err
	}
	if err := p.validateCredentials(); err != nil {
		return err
	}
	if err := p.validateCapabilities(); err != nil {
		return err
	}
	if p.Output.SchemaRef != "" {
		if err := checkName("输出 SchemaRef", p.Output.SchemaRef); err != nil {
			return err
		}
	}
	return nil
}

func (p Profile) validateWorkspace() error {
	ws := p.Workspace
	if !ws.Scope.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 工作区作用域 %q 不在词表内", ws.Scope))
	}
	if !ws.Access.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 工作区访问档 %q 不在词表内（read-only/read-write）", ws.Access))
	}
	if ws.Backend != "" {
		if err := checkName("工作区 Backend", ws.Backend); err != nil {
			return err
		}
	}
	if _, err := worktree.New([]worktree.Workspace{{
		ID:       p.ID,
		ReadOnly: slices.Clone(ws.ReadOnly),
		Writable: slices.Clone(ws.Writable),
	}}); err != nil {
		return errors.Wrap(ErrInvalidProfile, "profile: "+err.Error())
	}
	if ws.Access == AccessReadOnly && len(ws.Writable) > 0 {
		return errors.Wrap(ErrInvalidProfile,
			"profile: 只读访问档不能声明可写区")
	}
	switch ws.Scope {
	case workspace.ScopeSharedReadOnly:
		if ws.Access != AccessReadOnly || len(ws.Writable) > 0 {
			return errors.Wrap(ErrInvalidProfile,
				"profile: shared-readonly 作用域必须是只读访问且没有可写区")
		}
	case workspace.ScopeIsolatedWritable:
		if ws.Access != AccessReadWrite || len(ws.Writable) == 0 {
			return errors.Wrap(ErrInvalidProfile,
				"profile: isolated-writable 作用域必须是读写访问且有可写区")
		}
	}
	return nil
}

func (p Profile) validatePermissions() error {
	perm := p.Permissions
	if !perm.Network.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 网络档 %q 不在词表内（none/allowlist/unrestricted）", perm.Network))
	}
	switch perm.Network {
	case NetworkAllowlist:
		if len(perm.Rules) == 0 {
			return errors.Wrap(ErrInvalidProfile,
				"profile: allowlist 必须给至少一条规则（空白名单应写 none）")
		}
	case NetworkNone, NetworkUnrestricted:
		if len(perm.Rules) > 0 {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 网络档 %q 不接受规则（规则只属于 allowlist）", perm.Network))
		}
	}
	for i, rule := range perm.Rules {
		if err := checkName(fmt.Sprintf("第 %d 条网络规则", i+1), rule); err != nil {
			return err
		}
	}
	if !perm.Filesystem.Valid() {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 文件系统访问档 %q 不在词表内", perm.Filesystem))
	}
	if perm.Filesystem != p.Workspace.Access {
		return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
			"profile: 文件系统权限 %q 与工作区访问档 %q 不一致",
			perm.Filesystem, p.Workspace.Access))
	}
	return nil
}

func (p Profile) validateBudget() error {
	b := p.Budget
	if b.MaxDuration != "" {
		d, err := time.ParseDuration(b.MaxDuration)
		if err != nil {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: MaxDuration %q 不是合法时长（如 600s）", b.MaxDuration))
		}
		if d < 0 {
			return errors.Wrap(ErrInvalidProfile, "profile: MaxDuration 不能为负")
		}
	}
	if b.MaxTokens < 0 || b.MaxRounds < 0 || b.MaxToolCalls < 0 {
		return errors.Wrap(ErrInvalidProfile, "profile: 预算不能为负")
	}
	return nil
}

func (p Profile) validateCredentials() error {
	seen := make(map[string]bool, len(p.Credentials))
	for i, cred := range p.Credentials {
		if err := checkName(fmt.Sprintf("第 %d 条凭证引用", i+1), cred.Ref); err != nil {
			return err
		}
		if seen[cred.Ref] {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 凭证引用 %q 重复", cred.Ref))
		}
		seen[cred.Ref] = true
	}
	return nil
}

func (p Profile) validateCapabilities() error {
	seen := make(map[delegate.Capability]string, len(p.Capabilities.Required)+len(p.Capabilities.Optional))
	for i, cap := range p.Capabilities.Required {
		if err := checkName(fmt.Sprintf("第 %d 条必需能力", i+1), string(cap)); err != nil {
			return err
		}
		if prev, ok := seen[cap]; ok {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 能力 %q 重复（%s 与 required）", cap, prev))
		}
		seen[cap] = "required"
	}
	for i, cap := range p.Capabilities.Optional {
		if err := checkName(fmt.Sprintf("第 %d 条可选能力", i+1), string(cap)); err != nil {
			return err
		}
		if prev, ok := seen[cap]; ok {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 能力 %q 重复（%s 与 optional）", cap, prev))
		}
		seen[cap] = "optional"
	}
	seenCmd := make(map[controlplane.CommandType]bool, len(p.Capabilities.Commands))
	for i, cmd := range p.Capabilities.Commands {
		if !controlplane.IsCommandType(cmd) {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 第 %d 条控制指令 %q 不在 K-02 词表内", i+1, cmd))
		}
		if seenCmd[cmd] {
			return errors.Wrap(ErrInvalidProfile, fmt.Sprintf(
				"profile: 控制指令 %q 重复", cmd))
		}
		seenCmd[cmd] = true
	}
	return nil
}

// ParseJSON 解析一份 Profile（严格：未知字段/多余内容/未知版本一律拒绝）。
//
// YAML 由宿主先转 JSON（本仓不引入 YAML 依赖）；字段名见结构体 json tag。
func ParseJSON(data []byte) (Profile, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var p Profile
	if err := dec.Decode(&p); err != nil {
		return Profile{}, errors.Wrap(ErrInvalidProfile, "profile: JSON 解析失败: "+err.Error())
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Profile{}, errors.Wrap(ErrInvalidProfile, "profile: JSON 末尾有多余内容")
	}
	if err := p.Validate(); err != nil {
		return Profile{}, err
	}
	return p, nil
}

// checkName 判身份/字符串字段：非空、无首尾空白、不含换行/NUL。
func checkName(field, v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.Wrap(ErrInvalidProfile, "profile: "+field+" 为空")
	}
	if v != strings.TrimSpace(v) {
		return errors.Wrap(ErrInvalidProfile, "profile: "+field+" 含首尾空白")
	}
	if strings.ContainsAny(v, "\x00\n\r") {
		return errors.Wrap(ErrInvalidProfile, "profile: "+field+" 含换行或 NUL")
	}
	return nil
}
