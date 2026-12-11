// k8sjobsession.go —— K8s Job 后端的会话驻留面（issue #66）：Pod 驻留。
//
// # 形态：Pod 活，环境就活（kubectl exec 进 Pod 的接法）
//
// 一步式 Exec 是「作业即 Job、跑完即删」；驻留形态拆开两件事：Create 起
// 一个**保活 Pod**（容器入口 Command = tail -f /dev/null，与 OpenSandbox
// 缺省入口同值），Exec 走 apiserver 的 exec 子资源进同一 Pod 执行
// （websocket v4.channel.k8s.io，kubectl exec 的同一线上契约——不引
// client-go，与一步式同一条零依赖纪律，管道见 k8sjobsessionexec.go），
// Destroy 删 Pod。工作目录、已安装依赖、进程内状态随 Pod 存活跨调用延续。
//
// # 与一步式的判据对齐
//
//   - 隔离与出站自报**原样继承**：驻留 Pod 与一步式作业同一张安全约束表
//     （runAsNonRoot / 只读 rootfs / drop ALL / seccomp / automount=false），
//     禁网路径同一条（逐会话 Egress 全拒策略 + 严格装配 + 探测 init 容器，
//     机制复用 k8sjobegress.go 全套——策略面按会话名隔离，同一命名空间
//     对账语义不变）；
//   - ExecutionID 幂等对账复用现有机制：确定性派生 Pod 名（与 k8sStableJobName
//     同一张 sanitize + 散列表，前缀区分形态）+ execution-id 标签核对；
//   - TTL 沿用 OpenSandbox 沙箱 TTL 形状（缺省 3600s、下限 60s、可装配
//     覆盖；泄漏兜底不是预算），兑现点是 Pod 的 activeDeadlineSeconds
//     （**服务端强制**，比 Docker 的进程内 reaper 更硬——引擎契约差异，
//     两份实现各自如实取最强的可用面）。
package containerbackend

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
)

// k8sSessionContainerName 会话驻留容器的名字（exec 子资源的 container 参数）。
//
// 本包自起名字：这一串拼写与一步式容器的 "job" 只是同形位置，概念不同
// ——会话容器不是作业，名字分开让 Pod log / exec 的目标在集群侧一眼可辨。
const k8sSessionContainerName = "session"

// Create 实现会话驻留面（Pod 驻留，见文件头）。
//
// 步骤契约：
//
//   - spec 校验与挂载白名单先于任何 apiserver 调用（与一步式同一闸）；
//   - ExecutionID 非空 ⇒ 对账先于创建：按派生名 GET Pod，活 Pod 且标签
//     相符 ⇒ 复用（不发创建请求）；终态/删除中的同名 Pod 且标签相符 ⇒
//     属主核验后按 UID 前置条件清理，再创建（会话要的是活环境）；标签
//     不符 ⇒ 拒绝（别人的 Pod，绝不动）；查询失败 ⇒ 拒绝创建（fail-closed）；
//   - 禁网路径同一步式：策略面对账（叠加语义）→ 建策略 → 读回校验，
//     建不出/读回不符 ⇒ ErrNetworkPolicy，Pod 根本不创建（fail-closed）；
//   - 创建结果分级复用 k8sjobidem 的四态（409 在幂等路径上 = 并发创建者
//     已建成，复用它）；创建结果不明（传输失败/5xx）⇒ 不删任何对象
//     （孤儿由 TTL 兜底——activeDeadlineSeconds 是服务端强制的，比一步式
//     的 ttlSecondsAfterFinished 更早收场）；
//   - Create 返回前等 Pod Running（exec 子资源只对 Running 的 Pod 有意义）；
//     等待失败 ⇒ 清理本次创建的 Pod 与策略（创建结果不明的除外）。
func (k *K8sJob) Create(ctx context.Context, spec SessionSpec) (Session, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if k.cfgErr != nil {
		return nil, k.cfgErr
	}
	if k.client == nil || k.endpoint == "" {
		return nil, errors.New("containerbackend: K8sJob 未装配（用 NewK8sJob 构造）")
	}
	if err := k.checkMounts(jobFromSpec(spec)); err != nil {
		return nil, err
	}
	ttl := sessionTTLFor(k.sessionTTL)

	ns := k.execNS()
	name := newK8sSessionName()
	if spec.ExecutionID != "" {
		name = sessionStableName(spec.ExecutionID)
		found, uid, live, err := k.reconcileSessionPod(ctx, ns, name, spec.ExecutionID)
		if err != nil {
			return nil, err
		}
		if found && live {
			// 命中活 Pod：复用（不再等就绪——它已经在跑；exec 对 Running
			// 的 Pod 直接成立）。TTL 归属原创建者，本侧重复设置无从谈起。
			return &k8sSession{k: k, ns: ns, name: name, uid: uid}, nil
		}
		// found && !live：reconcile 已按 UID 前置条件清理，照常创建。
	}

	policyCreated := false
	cleanupLocal := func(ctx context.Context) {
		if policyCreated {
			k.cleanup(ctx, ns, k.deleteNetworkPolicy, name)
		}
	}

	if k.networkPolicy {
		// 严格策略装配：与一步式逐字同一套（对账 → 建 → 读回校验）。
		if err := k8sCheckForeignPolicies(ctx, k, ns, name, spec.ExecutionID); err != nil {
			return nil, err
		}
		conflict, err := k.createNetworkPolicy(ctx, ns, name)
		if err != nil && !conflict {
			return nil, errors.Wrap(ErrNetworkPolicy, err.Error())
		}
		if err == nil {
			policyCreated = true
		}
		if verr := k.verifyNetworkPolicy(ctx, ns, name); verr != nil {
			cleanupLocal(async.DetachedContext(ctx))
			return nil, verr
		}
		policyCreated = true
	}

	podUID := ""
	outcome, uid, err := k.createSessionPod(ctx, ns, name, spec, ttl)
	switch {
	case err == nil:
		podUID = uid
	case outcome == k8sCreateConflict && spec.ExecutionID != "":
		// 对账（404）与创建之间的竞态窗口：同标识的并发创建者先到了。
		//
		// **归属必须复核**（issue #132）：409 只说明「同名 Pod 已存在」，没说
		// 「它是本执行标识的」。同名的非本 executions 家族对象（别的控制器
		// 建的、标签缺失的历史对象）落在这条路径上时，绝不能对着它建会话、
		// 更不能删它——判据与对账闸（reconcileSessionPod）同一口径：标签
		// 不符 ⇒ 拒绝（fail-closed）；复核读不到 ⇒ 拒绝（无法确认归属）。
		p, found, gerr := k.getPod(ctx, ns, name)
		if gerr != nil {
			cleanupLocal(async.DetachedContext(ctx))
			return nil, errors.Wrap(ErrAPICall,
				"containerbackend: 409 后复核同名 Pod 失败，拒绝复用（无法确认归属，fail-closed）: "+gerr.Error())
		}
		if !found {
			cleanupLocal(async.DetachedContext(ctx))
			return nil, errors.Wrap(ErrAPICall, fmt.Sprintf(
				"containerbackend: 409 后同名 Pod %s/%s 已不存在，拒绝复用（无法确认归属，fail-closed）", ns, name))
		}
		if got := p.Metadata.Labels[executionIDLabel]; got != spec.ExecutionID {
			cleanupLocal(async.DetachedContext(ctx))
			return nil, errors.Wrap(ErrAPICall, fmt.Sprintf(
				"containerbackend: 409 命中同名 Pod %s/%s 但执行标识不符（got=%q want=%q）——拒绝复用，绝不对别人的 Pod 建会话",
				ns, name, got, spec.ExecutionID))
		}
		podUID = p.Metadata.UID
	default:
		if outcome != k8sCreateUncertain {
			// 一定没建成：回收本次策略（创建结果不明的不动——孤儿由 TTL 兜底）。
			cleanupLocal(async.DetachedContext(ctx))
		}
		return nil, err
	}

	if err := k.waitSessionPodReady(ctx, ns, name); err != nil {
		// 就绪等待失败：Pod 没跑起来（或没跑起来就死了）。结果不明的创建
		// 不清理（可能砍掉已建成 Pod 的禁网面与本体）；其余按创建失败收场。
		if outcome == k8sCreated {
			cctx := async.DetachedContext(ctx)
			if podUID != "" {
				k.cleanupPodWithUID(cctx, ns, name, podUID)
			}
			cleanupLocal(cctx)
		}
		return nil, err
	}
	return &k8sSession{k: k, ns: ns, name: name, uid: podUID}, nil
}

// newK8sSessionName 生成 DNS label 形态的会话 Pod 名（base36 纳秒随机，
// 非幂等路径，与 newK8sJobName 同形）。
func newK8sSessionName() string {
	return "gak-sess-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// k8sSession 驻留会话句柄（Pod 驻留）。
type k8sSession struct {
	k    *K8sJob
	ns   string
	name string
	uid  string // 创建应答或对账补读的 metadata.uid（Destroy 的删除前置条件）

	mu     sync.Mutex
	closed bool
}

func (s *k8sSession) ID() string { return s.name }

// Exec 在驻留 Pod 内执行一次调用（kubectl exec 的线上契约：apiserver exec
// 子资源 + websocket v4.channel.k8s.io 通道，管道见 k8sjobsessionexec.go）。
//
// 步骤契约：
//
//   - argv 直进 exec 子资源的 command 序列（不经 shell，与一步式同表）；
//   - 墙钟到点 ⇒ 客户端收流收场（Result{OK=false, budget_exceeded}）。
//     **边界如实声明**：apiserver 的 exec 子资源没有逐调用的服务端中断面
//     （kubectl exec --timeout 同为客户端收场），客户端收场后 Pod 内进程
//     可能仍在跑——驻留形态不能删 Pod（杀了环境就没了），收场落在
//     「不再等待、不再采信」；
//   - 流结束而无终态 Status = 通道中断，调用终态不可判 ⇒ 基础设施故障；
//   - TTL 到点（activeDeadlineSeconds 服务端强杀）后 Pod 消失 ⇒ exec 404
//     = 基础设施故障（会话没了，宿主重建会话）。
func (s *k8sSession) Exec(ctx context.Context, call SessionCall) (backend.Result, error) {
	if err := aliveCtx(ctx); err != nil {
		return backend.Result{}, err
	}
	if err := call.Validate(); err != nil {
		return backend.Result{}, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return backend.Result{}, errors.Wrap(ErrSessionClosed,
			fmt.Sprintf("containerbackend: 会话 %s 已销毁", s.name))
	}
	s.mu.Unlock()

	return s.k.execInSessionPod(ctx, s.ns, s.name, k8sSessionContainerName, call)
}

// Destroy 删除驻留 Pod 与本次创建的禁网策略（幂等：本进程已销毁 ⇒ nil；
// Pod 已不在（404）或同名已换主（UID 不符，409）⇒ 亦按幂等成功处理）。
func (s *k8sSession) Destroy(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	k, ns, name, uid := s.k, s.ns, s.name, s.uid
	s.mu.Unlock()

	cctx, cancel := async.DetachedWithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := k.deletePodWithUID(cctx, ns, name, uid); err != nil {
		return err
	}
	// 策略回收尽力而为（Pod 已走，策略是会话级遗留；失败不掩盖主结果，
	// 策略孤儿只会拒绝不会放行，与一步式的 fail-safe 同向）。
	k.cleanup(cctx, ns, k.deleteNetworkPolicy, name)
	return nil
}
