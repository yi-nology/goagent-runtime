package workspace

import "github.com/oekit/pkg/errors"

// 错误哨兵（判定方按 errors.Is 认人；实现方复用，不要各造一套）。
var (
	// ErrInvalidSpec 工作区声明不合法（作用域/镜像/环境/挂载/预算等）。
	ErrInvalidSpec = errors.New("workspace: 工作区声明不合法")
	// ErrScopeViolation 作用域规则被违反（共享只读声明可写区、隔离可写没有
	// 可写区）。与 ErrInvalidSpec 分开：修法是改作用域或改声明，不是补字段。
	ErrScopeViolation = errors.New("workspace: 作用域规则被违反")
	// ErrUnsupportedNetworkAllow 声明了逐工作区网络白名单，但会话契约没有
	// 承载面——拒绝静默丢弃。
	ErrUnsupportedNetworkAllow = errors.New("workspace: 会话契约没有逐工作区网络白名单承载面（拒绝静默丢弃 Allow）")
	// ErrNotFound 工作区记录不存在。
	ErrNotFound = errors.New("workspace: 工作区记录不存在")
	// ErrStale 存储版本或记录代次已变化（CAS 失败）。
	ErrStale = errors.New("workspace: 工作区存储代次已变化（CAS 失败）")
	// ErrOwnerMismatch 工作区归属不一致。
	ErrOwnerMismatch = errors.New("workspace: 工作区归属不一致")
	// ErrStaleGeneration 工作区记录代次已过期（Attach 的负向判据）。
	ErrStaleGeneration = errors.New("workspace: 工作区记录代次已过期")
	// ErrDestroyed 工作区已销毁（之后的 Exec/Snapshot 拒绝服务）。
	ErrDestroyed = errors.New("workspace: 工作区已销毁")
	// ErrInUse 工作区正被另一个执行体持有（可写作用域的租约未过期）。
	ErrInUse = errors.New("workspace: 工作区正被另一个执行体持有")
	// ErrSpecConflict 同名工作区的环境声明已变化。拒绝隐式换环境：旧会话里
	// 装的依赖、环境变量、凭证都还属于旧声明。
	ErrSpecConflict = errors.New("workspace: 同名工作区的环境声明已变化（拒绝隐式换环境）")
	// ErrWriteConflict 可写区与另一个活动工作区重叠。
	ErrWriteConflict = errors.New("workspace: 可写区与另一个活动工作区重叠")
	// ErrReadOnly 工作区没有可写区（声明面的写拒绝）。
	ErrReadOnly = errors.New("workspace: 工作区没有可写区（写操作拒绝）")
	// ErrCredentialResolverMissing 声明了凭证引用，但没有注入解析器。
	ErrCredentialResolverMissing = errors.New("workspace: 声明了凭证引用但没有凭证解析器")
	// ErrEnvConflict 凭证解析出的环境变量与声明重复——不静默覆盖。
	ErrEnvConflict = errors.New("workspace: 凭证解析出的环境变量与声明重复")
	// ErrNoSnapshotter 需要快照但没有注入快照器。
	ErrNoSnapshotter = errors.New("workspace: 没有可用的工作区快照器")
	// ErrCorruptRecord 记录内容不自洽（指纹与声明不符、身份/修订不匹配）。
	ErrCorruptRecord = errors.New("workspace: 工作区记录内容不自洽")
	// ErrInvalidSession 后端返回了没有标识的会话句柄。
	ErrInvalidSession = errors.New("workspace: 执行后端返回了没有标识的会话")
	// ErrNilBackend 没有注入执行后端。
	ErrNilBackend = errors.New("workspace: 没有注入执行后端")
	// ErrNilStore 没有注入工作区存储。
	ErrNilStore = errors.New("workspace: 没有注入工作区存储")
	// ErrGC 回收过程有失败（明细见 GCReport.Failed）。
	ErrGC = errors.New("workspace: 工作区回收失败")
)
