package workspace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/artifact"
	kernelbackend "github.com/yi-nology/goagent-kernel/backend"
	"github.com/yi-nology/goagent-kernel/worktree"

	"github.com/yi-nology/goagent-runtime/containerbackend"
)

// 生命周期缺省值。
const (
	// DefaultTTL 工作区记录的缺省存活时间（泄漏兜底，不是预算）。
	DefaultTTL = time.Hour
	// DefaultLeaseTTL 可写作用域缺省租约宽度；超过它没有续租即视为执行体
	// 失联，允许按复用策略接管。
	DefaultLeaseTTL = 5 * time.Minute
)

// Scope 工作区作用域（宿主词形，本包只判形态）。
type Scope string

const (
	// ScopeTask 任务级：单次脚本执行；缺省不复用。
	ScopeTask Scope = "task"
	// ScopeRun 运行级：整个运行跨步骤延续；缺省复用。
	ScopeRun Scope = "run"
	// ScopeSession 会话级：多轮交互跨回合延续；缺省复用。
	ScopeSession Scope = "session"
	// ScopeSharedReadOnly 共享只读：多个执行体读同一份证据。可写区必须为空，
	// 所有挂载必须只读。
	ScopeSharedReadOnly Scope = "shared-readonly"
	// ScopeIsolatedWritable 隔离可写：独立审查/方案生成。必须有可写区，且
	// 与其它活动工作区的可写区不得重叠。
	ScopeIsolatedWritable Scope = "isolated-writable"
)

// AllScopes 返回全部作用域（声明面与测试共用一份词表）。
func AllScopes() []Scope {
	return []Scope{
		ScopeTask,
		ScopeRun,
		ScopeSession,
		ScopeSharedReadOnly,
		ScopeIsolatedWritable,
	}
}

// Valid 判作用域是否在词表内。
func (s Scope) Valid() bool {
	switch s {
	case ScopeTask, ScopeRun, ScopeSession, ScopeSharedReadOnly, ScopeIsolatedWritable:
		return true
	default:
		return false
	}
}

// String 作用域词面。
func (s Scope) String() string { return string(s) }

// writable 该作用域是否允许写（共享只读是纯读作用域）。
func (s Scope) writable() bool { return s != ScopeSharedReadOnly }

// defaultReuse 作用域的缺省复用策略：任务级与独立可写默认不复用（独立审查
// 需要干净环境），运行/会话/共享只读默认复用。
func (s Scope) defaultReuse() ReusePolicy {
	switch s {
	case ScopeTask, ScopeIsolatedWritable:
		return ReuseNever
	default:
		return ReuseAlways
	}
}

// ReusePolicy 复用策略。
type ReusePolicy string

const (
	// ReuseAuto 按作用域缺省（零值即此档）。
	ReuseAuto ReusePolicy = "auto"
	// ReuseAlways 租约过期后允许另一个执行体接管既有环境。
	ReuseAlways ReusePolicy = "always"
	// ReuseNever 不复用：同一归属的同一执行体重入仍是幂等命中，但不同执行体
	// 必须显式 Destroy 后重建；租约过期也不自动接管。
	ReuseNever ReusePolicy = "never"
)

// Valid 判复用策略是否在词表内（空串按 auto）。
func (r ReusePolicy) Valid() bool {
	switch r {
	case "", ReuseAuto, ReuseAlways, ReuseNever:
		return true
	default:
		return false
	}
}

// resolve 返回具体策略（auto 按作用域缺省解算）。
func (r ReusePolicy) resolve(scope Scope) ReusePolicy {
	if r == "" || r == ReuseAuto {
		return scope.defaultReuse()
	}
	return r
}

// Lifecycle 工作区生命周期配置。
type Lifecycle struct {
	// TTL 记录侧存活时间（零值 = DefaultTTL）。到点由 Manager.GC 回收；
	// 它**不是**执行预算（逐调用墙钟在 SessionCall.Budget）。
	TTL time.Duration
	// Reuse 复用策略（零值 = ReuseAuto）。
	Reuse ReusePolicy
	// SnapshotOnDestroy 销毁前先快照；没有快照器时 Prepare/Destroy 明确失败。
	SnapshotOnDestroy bool
}

// effectiveTTL 返回具体 TTL。
func (l Lifecycle) effectiveTTL() time.Duration {
	if l.TTL == 0 {
		return DefaultTTL
	}
	return l.TTL
}

// Validate 判生命周期配置是否自洽。
func (l Lifecycle) Validate() error {
	if l.TTL < 0 {
		return errors.Wrap(ErrInvalidSpec, "workspace: TTL 不能为负")
	}
	if !l.Reuse.Valid() {
		return errors.Wrap(ErrInvalidSpec, fmt.Sprintf("workspace: 复用策略 %q 不在词表内（auto/always/never）", l.Reuse))
	}
	return nil
}

// Resources 工作区资源上限。
//
// 当前会话契约能兑现的只有内存上限（`sandbox.Budget.MaxMemory`）；CPU/磁盘/
// PID 没有承载面，属于后端/宿主配置，本包不假装接受。内存 >0 时要求后端
// 实现 kernel `backend.Capable` 且自报兜得住。
type Resources struct {
	// Memory 内存上限（字节；0 = 不要求）。
	Memory int64
}

// Network 工作区网络策略。
//
// `containerbackend.SessionBackend` 的创建声明（SessionSpec）没有逐工作区
// 出站档位字段：出站能力由后端**静态自报**（`backend.EgressEnforcer`），
// 会话契约承诺该自报对会话同样成立。因此本包只接受「要求档位」，由能力
// 问询兑现；逐工作区白名单（Allow）没有承载面，非空即拒绝——不静默丢弃。
type Network struct {
	// Mode 要求的出站档位（零值 = 不要求）。
	Mode sandbox.EgressMode
	// Allow 逐工作区白名单目标（当前契约不支持，非空即拒绝）。
	Allow []string
}

// CredentialRef 凭证引用：只引用，不内联。
type CredentialRef struct {
	// Ref 宿主凭证系统中的标识（如 secret 名/版本）。
	Ref string
}

// Validate 判凭证引用是否自洽。
func (c CredentialRef) Validate() error {
	if err := checkName("凭证引用", c.Ref); err != nil {
		return err
	}
	return nil
}

// Spec 一个工作区的创建声明：作用域 + 归属 + 驻留环境 + 生命周期。
type Spec struct {
	// ID 工作区标识（同一 ID 的环境声明不可变；换声明必须换 ID 或先 Destroy）。
	ID string
	// Scope 作用域。
	Scope Scope
	// Owner 工作区归属（运行/会话/任务标识；同一工作区的修订身份不可变）。
	Owner string
	// Executor 创建/最近一次 Prepare 的执行体身份（副本/代理实例）。可写
	// 作用域靠它判「同一工作区不被两个执行体同时写」；接管后的当前持有者
	// 以 Record.LeaseExecutor 为准（Handle.Executor 返回后者）。
	Executor string
	// Image 镜像引用（带 digest 的引用原样携带）。指纹按原样字符串计算——
	// 要保证「同镜像摘要才复用」，请用 `name@sha256:…` 钉住；浮动 tag 的
	// 后端解析变化本包看不见。
	Image string
	// Env 非机密环境变量（K=V）；机密走 Credentials。
	Env []string
	// Mounts 挂载声明（创建期一次挂定；共享只读作用域必须全部只读）。
	Mounts []kernelbackend.Mount
	// WorkDir 驻留环境缺省工作目录。
	WorkDir string
	// Resources 资源上限（当前只有内存可兑现）。
	Resources Resources
	// Network 网络策略（当前只有档位可兑现）。
	Network Network
	// Credentials 凭证引用（创建时由解析器解析为环境变量）。
	Credentials []CredentialRef
	// Lifecycle 生命周期配置。
	Lifecycle Lifecycle
	// Writable 可写区声明（worktree 相对路径词表：目录前缀/后缀/精确路径）。
	Writable []string
	// ReadOnly 只读区声明（同上）。
	ReadOnly []string
}

// Validate 判声明是否自洽（不满足即报错，不静默补全）。
func (s Spec) Validate() error {
	if err := checkName("工作区 ID", s.ID); err != nil {
		return err
	}
	if !s.Scope.Valid() {
		return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
			"workspace: 作用域 %q 不在词表内（task/run/session/shared-readonly/isolated-writable）", s.Scope))
	}
	if err := checkName("工作区归属 Owner", s.Owner); err != nil {
		return err
	}
	if err := checkName("执行体 Executor", s.Executor); err != nil {
		return err
	}
	if err := checkName("镜像", s.Image); err != nil {
		return err
	}
	if err := validateEnv(s.Env); err != nil {
		return err
	}
	for i, m := range s.Mounts {
		if err := checkName(fmt.Sprintf("第 %d 个挂载的 Source", i+1), m.Source); err != nil {
			return err
		}
		if err := checkName(fmt.Sprintf("第 %d 个挂载的 Target", i+1), m.Target); err != nil {
			return err
		}
	}
	if s.Resources.Memory < 0 {
		return errors.Wrap(ErrInvalidSpec, "workspace: 内存上限不能为负")
	}
	if !s.Network.Mode.Valid() {
		return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
			"workspace: 出站档位 %d 不在词表内（unrestricted/proxy/denied）", int(s.Network.Mode)))
	}
	if len(s.Network.Allow) > 0 {
		return errors.Wrap(ErrUnsupportedNetworkAllow,
			"workspace: 会话契约只承载出站档位，不承载逐工作区白名单")
	}
	if err := s.Lifecycle.Validate(); err != nil {
		return err
	}
	if err := validateCredentials(s.Credentials); err != nil {
		return err
	}
	// worktree 自检：ID 非空、路径词表合法、只读/可写不重叠。
	if _, err := worktree.New([]worktree.Workspace{s.worktree()}); err != nil {
		return errors.Wrap(ErrInvalidSpec, "workspace: "+err.Error())
	}
	switch s.Scope {
	case ScopeSharedReadOnly:
		if len(s.Writable) > 0 {
			return errors.Wrap(ErrScopeViolation,
				"workspace: 共享只读作用域声明了可写区（写拒绝是声明面的判据）")
		}
		for i, m := range s.Mounts {
			if !m.ReadOnly {
				return errors.Wrap(ErrScopeViolation, fmt.Sprintf(
					"workspace: 共享只读作用域的第 %d 个挂载不是只读——共享证据可被改写", i+1))
			}
		}
	case ScopeIsolatedWritable:
		if len(s.Writable) == 0 {
			return errors.Wrap(ErrScopeViolation,
				"workspace: 隔离可写作用域没有可写区（那就不是隔离可写）")
		}
	}
	return nil
}

// normalize 补缺省值（不改变语义）。
func (s Spec) normalize() Spec {
	if s.Lifecycle.TTL == 0 {
		s.Lifecycle.TTL = DefaultTTL
	}
	if s.Lifecycle.Reuse == "" {
		s.Lifecycle.Reuse = ReuseAuto
	}
	return s
}

// ref 工作区的不可变身份。
func (s Spec) ref() artifact.WorkspaceRef {
	return artifact.WorkspaceRef{ID: s.ID, Scope: string(s.Scope), Owner: s.Owner}
}

// worktree 把声明投影成 kernel worktree 的工作区（路径词表原样携带）。
func (s Spec) worktree() worktree.Workspace {
	return worktree.Workspace{
		ID:       s.ID,
		ReadOnly: slices.Clone(s.ReadOnly),
		Writable: slices.Clone(s.Writable),
	}
}

// fingerprintDoc 环境指纹的规范化形状（字段序固定，不随 map 迭代变化）。
type fingerprintDoc struct {
	Scope       string     `json:"scope"`
	Image       string     `json:"image"`
	Mounts      []mountDoc `json:"mounts"`
	WorkDir     string     `json:"workdir"`
	Env         []string   `json:"env"`
	Credentials []string   `json:"credentials"`
	Network     networkDoc `json:"network"`
	Memory      int64      `json:"memory"`
	Writable    []string   `json:"writable"`
	ReadOnly    []string   `json:"read_only"`
}

type mountDoc struct {
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
}

type networkDoc struct {
	Mode  int      `json:"mode"`
	Allow []string `json:"allow"`
}

// Fingerprint 环境指纹：复用命中判据。
//
// 进指纹的项都是「驻留环境里会被执行体看见/摸到」的声明；生命周期配置
// （TTL/复用策略/销毁快照）不进——它们不改变环境。凭证只以引用进指纹，
// 解析值不参与（轮换凭据请让引用带版本，或先 Destroy 再 Prepare）。
func (s Spec) Fingerprint() (artifact.Digest, error) {
	doc := fingerprintDoc{
		Scope:       string(s.Scope),
		Image:       s.Image,
		WorkDir:     s.WorkDir,
		Env:         slices.Clone(s.Env),
		Credentials: make([]string, 0, len(s.Credentials)),
		Network:     networkDoc{Mode: int(s.Network.Mode), Allow: slices.Clone(s.Network.Allow)},
		Memory:      s.Resources.Memory,
		Writable:    slices.Clone(s.Writable),
		ReadOnly:    slices.Clone(s.ReadOnly),
	}
	slices.Sort(doc.Env)
	slices.Sort(doc.Writable)
	slices.Sort(doc.ReadOnly)
	for _, c := range s.Credentials {
		doc.Credentials = append(doc.Credentials, c.Ref)
	}
	slices.Sort(doc.Credentials)
	doc.Mounts = make([]mountDoc, 0, len(s.Mounts))
	for _, m := range s.Mounts {
		doc.Mounts = append(doc.Mounts, mountDoc{Source: m.Source, Target: m.Target, ReadOnly: m.ReadOnly})
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return artifact.Digest{}, errors.Wrap(err, "workspace: 环境指纹规范化失败")
	}
	return artifact.NewDigest(body), nil
}

// sessionExecutionID 工作区 ID → 会话幂等键。
//
// 工作区 ID 是宿主词形（可能带 /、超过 63 字符），而会话幂等键必须能骑进
// 资源标签。这里做确定性派生（同 ID 同键、跨进程一致），不携带原 ID：
// 标签值里塞路径既不合词表，也把宿主内部标识带进引擎资源名。
func sessionExecutionID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return "ws-" + hex.EncodeToString(sum[:12])
}

// sessionSpec 构造驻留环境创建声明；resolved 是凭证解析出的环境项。
func (s Spec) sessionSpec(resolved []string) (containerbackend.SessionSpec, error) {
	env, err := mergeEnv(s.Env, resolved)
	if err != nil {
		return containerbackend.SessionSpec{}, err
	}
	spec := containerbackend.SessionSpec{
		Image:       s.Image,
		Env:         env,
		Mounts:      slices.Clone(s.Mounts),
		WorkDir:     s.WorkDir,
		Budget:      sandbox.Budget{MaxMemory: s.Resources.Memory},
		ExecutionID: sessionExecutionID(s.ID),
	}
	if err := spec.Validate(); err != nil {
		return containerbackend.SessionSpec{}, errors.Wrap(err, "workspace: 驻留环境声明不合法")
	}
	return spec, nil
}

// validateEnv 判环境变量声明：每条 K=V、键非空且无首尾空白、键不重复。
// 错误文案只报键与序号——值可能是宿主误放进去的机密。
func validateEnv(entries []string) error {
	seen := make(map[string]bool, len(entries))
	for i, kv := range entries {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
				"workspace: 第 %d 条环境变量不是合法的 K=V 形态", i+1))
		}
		if k != strings.TrimSpace(k) {
			return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
				"workspace: 第 %d 条环境变量的键含首尾空白", i+1))
		}
		if seen[k] {
			return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
				"workspace: 环境变量键 %q 重复（不静默覆盖）", k))
		}
		seen[k] = true
	}
	return nil
}

// mergeEnv 合并声明环境与凭证解析环境：键冲突即拒绝（不静默覆盖），返回
// 按整条排序的确定性结果。错误文案不携带值。
func mergeEnv(base, resolved []string) ([]string, error) {
	if err := validateEnv(base); err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(base)+len(resolved))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		seen[k] = true
	}
	out := make([]string, 0, len(base)+len(resolved))
	out = append(out, base...)
	for i, kv := range resolved {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || strings.TrimSpace(k) == "" || k != strings.TrimSpace(k) {
			return nil, errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
				"workspace: 凭证解析出的第 %d 条环境变量不是合法的 K=V 形态", i+1))
		}
		if seen[k] {
			return nil, errors.Wrap(ErrEnvConflict, fmt.Sprintf(
				"workspace: 凭证与声明都提供了环境变量键 %q（不静默覆盖）", k))
		}
		seen[k] = true
		out = append(out, kv)
	}
	slices.Sort(out)
	return out, nil
}

// validateCredentials 判凭证引用：每条非空、不重复。
func validateCredentials(refs []CredentialRef) error {
	seen := make(map[string]bool, len(refs))
	for i, c := range refs {
		if err := c.Validate(); err != nil {
			return errors.Wrap(err, fmt.Sprintf("workspace: 第 %d 条凭证引用", i+1))
		}
		if seen[c.Ref] {
			return errors.Wrap(ErrInvalidSpec, fmt.Sprintf(
				"workspace: 凭证引用 %q 重复", c.Ref))
		}
		seen[c.Ref] = true
	}
	return nil
}

// checkName 判一个身份串：非空、无首尾空白、不含换行/NUL（日志与资源标签
// 不能承载不可见字符）。
func checkName(field, v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.Wrap(ErrInvalidSpec, "workspace: "+field+" 为空")
	}
	if v != strings.TrimSpace(v) {
		return errors.Wrap(ErrInvalidSpec, "workspace: "+field+" 含首尾空白")
	}
	if strings.ContainsAny(v, "\x00\n\r") {
		return errors.Wrap(ErrInvalidSpec, "workspace: "+field+" 含换行或 NUL")
	}
	return nil
}
