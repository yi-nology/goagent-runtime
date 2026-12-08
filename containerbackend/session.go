// session.go —— 会话驻留面（issue #66）：与一步式 Exec 并存的分立生命周期
// `Create(Spec) → Exec(call) → Destroy`。
//
// # 为什么它是可选面而不是 Backend 的必选方法
//
// 与内核 backend.EgressEnforcer / backend.Capable 同一条纪律的同一形状：
// 驻留形态不是每个执行后端都有的能力（进程内兜底后端没有「驻留」可言），
// 必选方法会逼着没有它的实现撒谎或报错。后端**实现即声明**——宿主以类型
// 断言问询：
//
//	sb, ok := any(backend).(containerbackend.SessionBackend)
//	if !ok { /* 该后端没有会话驻留面，走一步式 */ }
//	sess, err := sb.Create(ctx, containerbackend.SessionSpec{Image: "…", ExecutionID: "run-1"})
//	res, err := sess.Exec(ctx, containerbackend.SessionCall{CallID: "call-1", Args: []string{"bash", "-lc", "cd /w && make"}})
//	err = sess.Destroy(ctx)
//
// # 为什么判据面在本包而不进内核
//
// 内核 `backend.Backend` 的一步式契约（Exec(ctx, Job)）与本面的判据语义
// **完全共享**（backend.Result 两层失败判据、Job 词表、预算字段逐字复用），
// 但生命周期本体（驻留对象怎么建、怎么兜底、怎么销毁）随真实引擎形态演进
// ——issue #66 的判据是「与一步式并存，不改变现有判据语义」。让内核契约面
// 保持一步式不动，驻留面单列 Experimental 在参考实现侧演进：演进不构成
// 对内核契约的任何改动，宿主抄参考实现时不背新兼容面。
//
// # 会话驻留面的定级
//
// 会话驻留面是实验性 API（Experimental，since v0.11.0）：随真实引擎形态与宿主实测演进，
// 可随时改、删、拆，不承诺兼容（定级规则见 api-lifecycle.yaml 与
// docs/api-compat.md 的分级语义；包级定级基线见 api-lifecycle.yaml 的
// containerbackend 条目）。
//
// # 输出无上限（会话面的边界声明）
//
// 会话面的输出**没有上限**：一步式有 Capable() 如实自报「兜不住输出截断」
// （要求 MaxBytes 时返回 false，不占便宜），会话面**没有等价字段**
// ——SessionCall 无 MaxBytes，三份实现都把输出原样累积、原样带回。
//
// ⇒ 宿主须自行约束：不要在会话里跑无界输出的命令（cat 大文件、无界日志
// 转储、无限打印），否则一条命令就能把宿主进程内存打爆。
//
// 要不要给 SessionCall 加 MaxBytes 字段属**另行裁定**（加了就涉及三后端
// 兑现，不是本仓单方面能定的），本单只把边界写明（issue #131）。
//
// # 三条语义纪律（判据面，三份实现按此对齐）
//
//  1. **两层失败判据与一步式逐字同源**：Exec 返回 error = 后端基础设施故障
//     （调用没跑起来 / 会话没了）；返回 Result 且 OK=false = 调用自己失败。
//     不许混在一个通道里。SessionSpec / SessionCall 的词表校验复用
//     backend.Job.Validate（镜像必填、Env K=V、挂载两端、预算非负、
//     ExecutionID 标签值形态）。
//  2. **ExecutionID 幂等对账复用现有机制**：SessionSpec.ExecutionID 走
//     各实现既有的「确定性派生名 + 对账先于创建」（K8s=稳定 Pod 名 + 标签
//     核对，OpenSandbox=metadata 过滤，Docker=同名容器 inspect + 标签核对
//     ——与 K8s 同一张派生表）。同标识的活会话命中即复用，不发第二次创建；
//     对账不了 ⇒ 拒绝创建（fail-closed）。
//  3. **驻留对象的 TTL 是泄漏兜底，不是预算**：沿用 OpenSandbox 沙箱 TTL
//     的形状——缺省 3600s、下限 60s、可装配覆盖；逐调用墙钟是 SessionCall.
//     Budget.WallClock，与 TTL 两个轴各管各的。TTL 到点 ⇒ 驻留对象被收场
//     （服务端 TTL 或本侧 reaper），之后 Exec 报基础设施故障——会话没了是
//     环境侧事实，宿主按「重建会话」处理。
package containerbackend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// ErrSessionClosed 会话已在本进程内 Destroy：之后的 Exec / Destroy 拒绝服务。
//
// 与「驻留对象被引擎/服务侧收场」（TTL 到点、被宿主运维删除）区分开：那是
// 基础设施故障（各实现的 ErrEngineCall / ErrAPICall / ErrOpenSandboxCall
// 族），修法是重建会话；本错误是宿主自己的生命周期用错了，修法是改调用序。
var ErrSessionClosed = errors.New("containerbackend: 会话已销毁（Destroy 之后的调用拒绝服务）")

// 会话 TTL 的形状常量（沿用 OpenSandbox 沙箱 TTL：缺省与下限同一套值）。
const (
	// sessionDefaultTTLSeconds 会话缺省 TTL（秒）——泄漏兜底的缺省宽度。
	sessionDefaultTTLSeconds = openSandboxDefaultTTL
	// sessionMinTTLSeconds 会话 TTL 下限（秒）——短于它的 TTL 不是兜底，
	// 是「定时拆自己的台」。
	sessionMinTTLSeconds = openSandboxMinTTL
)

// 会话驻留面复用 k8sjobidem.go 的 executionIDLabel 作为执行标识在资源上的
// 绑定键（K8s 对象标签 / Docker 容器标签同一键，注释与认人判据见彼处）；
// OpenSandbox 走 metadata 词表（键名 "execution-id"，服务侧线上契约）。

// SessionBackend 可选会话驻留面（Experimental，v0.11.0 起）。
//
// 实现方承诺：Create 兑现 spec 的隔离与预算声明（与一步式 Exec 同一张
// 自报表——Isolation / Egress / Capable 对会话同样成立）；Exec 不改变
// backend.Result 的两层失败判据；Destroy 幂等。
type SessionBackend interface {
	// Create 创建一个驻留会话（或对账命中时返回既有会话）。
	//
	// spec.ExecutionID 非空时对账先于创建：同标识的**活**会话命中即复用
	// （不发创建请求）；对账查询失败 ⇒ 拒绝创建（fail-closed）；命中的是
	// 终态/垂死的同名资源 ⇒ 属主核验后清理重建（会话要的是活环境，不是
	// 一步式那样等终态）。
	Create(ctx context.Context, spec SessionSpec) (Session, error)
}

// Session 一个驻留会话的句柄：Create 与 Destroy 之间，环境状态（工作目录、
// 已安装依赖、进程内状态）跨调用延续。
//
// 并发约定：同一会话上的 Exec 调用**可并发**（各自独立的执行通道），但语义
// 上共享同一份环境——并发调用的可见性顺序由被调用方（shell / 进程）语义
// 决定，本面不串行化；Destroy 与 Exec 并发时，在途调用以基础设施故障收场。
type Session interface {
	// ID 会话在后端侧的标识（容器 ID / Pod 名 / 沙箱 ID）。日志与对账用。
	ID() string
	// Exec 在驻留环境内执行一次调用。
	//
	// 判据与一步式 Exec 逐字同源：error = 基础设施故障（会话没了 / 通道
	// 断了）；Result{OK=false} = 调用自己失败（非零退出 / 预算到点）。
	// call.CallID 骑进 Result.Detail["call_id"]（可观测面，宿主台账的
	// 对账锚）；**调用级的「至多一次」本面不承诺**——三份实现的执行通道
	// 都不承载调用终态（响应丢失后无从回读），跨进程的去重归宿主与
	// SideEffect 台账（与一步式 OpenSandbox 的边界声明同一条）。
	Exec(ctx context.Context, call SessionCall) (backend.Result, error)
	// Destroy 销毁会话并回收驻留对象。幂等：重复 Destroy 返回 nil；对端已
	// 不在（404）同样按幂等成功处理。销毁失败不静默——驻留对象是泄漏面，
	// 它会一直占着资源直到 TTL 兜底。
	Destroy(ctx context.Context) error
}

// SessionSpec 会话的创建声明：驻留环境的镜像、环境变量、挂载与创建期预算。
//
// 词表与 backend.Job 同一张表（复用 Validate）；差异只有两条：没有 Args
// （驻留环境的入口进程由后端钉成保活形态，调用参数属 SessionCall），
// ExecutionID 是会话级幂等键（对账复用现有机制）。
type SessionSpec struct {
	// Image 镜像引用（带 digest 的引用原样携带，与一步式同一条纪律）。
	Image string
	// Env 环境变量（K=V 白名单），注入驻留环境——会话内所有调用可见。
	Env []string
	// Mounts 挂载声明（创建期一次挂定；过各实现的 MountPolicy 白名单）。
	Mounts []backend.Mount
	// WorkDir 驻留环境的缺省工作目录（逐调用可用 SessionCall.WorkDir 覆盖）。
	WorkDir string
	// Budget 创建期预算：MaxMemory 兑现在驻留对象的资源上限上（Capable
	// 承诺的兑现点）。WallClock 属**逐调用**轴，这里不解释（填了不报错，
	// 但没有一步式那种「作业墙钟」语义）。
	Budget sandbox.Budget
	// ExecutionID 会话级幂等键（复用一步式的对账机制，见 SessionBackend.Create）。
	// 空 = 非幂等路径：响应丢失后重试可能产生第二份驻留环境。
	ExecutionID string
}

// SessionCall 会话内的一次调用声明：argv、调用级环境与预算。
//
// 与 backend.Job 的差异：没有 Image / Mounts（驻留环境创建期已定，调用级
// 换镜像换挂载是「另一个会话」的语义）；Args 必填（保活入口不解释调用，
// 空 argv 无从执行——与一步式 OpenSandbox 的响亮拒绝同一判据）。
//
// 输出无上限（包注释「输出无上限」一节）：本面没有 MaxBytes 字段，一次调用的
// 输出多少都收——宿主须自行约束命令的输出量。
type SessionCall struct {
	// CallID 调用标识：骑进 Result.Detail["call_id"]（宿主台账/日志的
	// 对账锚）。可选；本面不拿它做执行级幂等（边界见 Session.Exec 注释）。
	CallID string
	// Args 完整命令（argv 形态，不经 shell——三份实现的执行通道同一张表；
	// 要 shell 语义请显式写 {"bash","-lc",…}）。
	Args []string
	// Env 调用级环境变量（K=V 白名单），随调用下发给执行通道；会话环境
	// 在创建时已注入驻留对象，这里不重复注入。
	Env []string
	// WorkDir 本次调用的工作目录（空 = 会话缺省 / 驻留环境缺省）。
	WorkDir string
	// Budget 逐调用预算：WallClock 到点 ⇒ 调用收场（Result{OK=false,
	// Detail.budget_exceeded=wall_clock}），不是基础设施故障。MaxMemory 在
	// 调用级不可兑现（驻留对象的资源上限创建期已定），非零值被拒绝——
	// 「调用级兜内存」是一步式作业才有的形状，会话里假装兜得住就是说谎。
	Budget sandbox.Budget
}

// Validate 判会话声明是否自洽（复用 backend.Job.Validate 的同一张词表；
// 镜像锚点必填、Env K=V、挂载两端、预算非负、ExecutionID 标签值形态）。
func (s SessionSpec) Validate() error {
	j := backend.Job{
		Image:       s.Image,
		Env:         s.Env,
		Mounts:      s.Mounts,
		WorkDir:     s.WorkDir,
		Budget:      s.Budget,
		ExecutionID: s.ExecutionID,
	}
	if err := j.Validate(); err != nil {
		return errors.New("containerbackend: " + err.Error())
	}
	return nil
}

// Validate 判调用声明是否自洽。
//
//   - 复用 backend.Job.Validate（argv / Env / WorkDir / 预算词表）；
//   - Args 必填：空 argv 无从执行（响亮拒绝，不静默跑保活入口）；
//   - MaxMemory 必须为零：调用级内存上限在驻留形态里不存在，假装接受
//     就是「声明面说谎」（创建期已定的资源上限是唯一真相）。
func (c SessionCall) Validate() error {
	j := backend.Job{
		Image:   "session-call", // 占位锚点：词表校验复用，镜像在调用级无意义
		Args:    c.Args,
		Env:     c.Env,
		WorkDir: c.WorkDir,
		Budget:  c.Budget,
	}
	if err := j.Validate(); err != nil {
		return errors.New("containerbackend: " + err.Error())
	}
	if len(c.Args) == 0 {
		return errors.New("containerbackend: 会话调用没有 argv——保活入口不解释调用，请把完整命令写进 Args")
	}
	if c.Budget.MaxMemory != 0 {
		return errors.New("containerbackend: 会话调用不接受 MaxMemory——驻留对象的资源上限创建期已定，调用级兜内存不存在")
	}
	return nil
}

// sessionStableName 会话标识 → 稳定资源名（DNS-1123 label 词表）：确定性
// 派生（同标识同名，跨进程一致），语义前缀保留可读性（gak-sess-，与一步式
// 作业的 gak-job- 前缀区分形态），散列尾防碰撞。**一张派生表两处用**
// （Docker 容器名 / K8s 会话 Pod 名，issue #66）——同一业务动作在任一后端
// 都派生同名，对账互不误伤；派生表本体与 k8sSanitizeDNSLabel 同源。
func sessionStableName(executionID string) string {
	prefix := k8sSanitizeDNSLabel(executionID)
	if len(prefix) > 24 {
		prefix = strings.Trim(prefix[:24], "-")
	}
	if prefix == "" {
		prefix = "exec"
	}
	sum := sha256.Sum256([]byte(executionID))
	return fmt.Sprintf("gak-sess-%s-%s", prefix, hex.EncodeToString(sum[:])[:12])
}

// sessionTTLFor 会话 TTL（秒）：装配值为泄漏兜底，低于下限抬到下限，未
// 装配取缺省（沿用 OpenSandbox 沙箱 TTL 的钳形；会话没有「作业墙钟抬高」
// ——逐调用墙钟是 SessionCall 的轴，TTL 只兜泄漏）。
func sessionTTLFor(ttl int) int {
	if ttl <= 0 {
		return sessionDefaultTTLSeconds
	}
	if ttl < sessionMinTTLSeconds {
		return sessionMinTTLSeconds
	}
	return ttl
}

// sessionDetail 会话调用的公共 Detail 面（三实现同表：宿主按键读，不按
// 实现猜）。idKind 由各实现填（container / pod / sandbox）。
func sessionDetail(idKind, id, callID string) map[string]any {
	d := map[string]any{"session_id": id, "session_kind": idKind}
	if callID != "" {
		d["call_id"] = callID
	}
	return d
}

// aliveCtx 校验 context 在调用前还活着（执行通道没有「取消之后还能跑」
// 的语义——取消的 ctx 只会产出收场路，不如在入口响亮拒绝）。
func aliveCtx(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return errors.New("containerbackend: 会话调用的 context 已取消: " + err.Error())
	}
	return nil
}
