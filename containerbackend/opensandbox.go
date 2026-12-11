// opensandbox.go —— OpenSandbox 沙箱服务的参考实现（第三份任务式执行后端）。
//
// # 它是什么
//
// OpenSandbox（github.com/opensandbox-group/OpenSandbox）是面向 AI agent 的
// 沙箱运行时服务：统一的沙箱生命周期 API + 沙箱内执行面（execd）+ 逐沙箱出站
// 策略，Docker / K8s / Firecracker MicroVM 皆可做后端。与 Docker Engine /
// K8s Job 两份实现的差别：隔离由**服务**兑现而非宿主本地引擎，故隔离档位随
// 部署形态变化（见 Isolation 的自报说明）。
//
// # 语义面 / 传输面
//
// 拆分同 dockerwire 的理由（单文件 400 行阈值）：自报什么、执行步骤契约在
// 本文件；HTTP 管道（lifecycle 请求骨架、execd SSE 解析）在
// opensandboxwire.go；禁网面的装配与校验在 opensandboxegress.go。
// 宿主改造接法时先读本文件。
//
// # 作业 → 沙箱的映射（语义契约，判据与实现按此对齐）
//
//   - backend.Job.Args 经 execd 以 **argv 形态**在镜像环境内执行（不经 shell，
//     不与镜像 ENTRYPOINT 组合——OpenSandbox 的 entrypoint 是沙箱入口进程，
//     不是「镜像入口点的透传」；要入口点+参数组合语义的作业请把完整命令
//     写进 Args）。空 Args 无从执行：镜像缺省入口在 OpenSandbox 契约里
//     无从得知，响亮拒绝。
//     ⚠ argv 形态要 execd release-1.2.x+：v1.1.0 镜像把 command 标成
//     required，argv-only 会吃 400 INVALID_REQUEST_BODY（实测）——部署侧把
//     [runtime].execd_image 升到 release-1.2.1+ 即可，本实现不回退 shell
//     形态（回退就是把注入面请回来，宁可响亮失败）。
//   - 沙箱入口进程固定为保活形态（["tail","-f","/dev/null"]，与官方 SDK 的
//     DefaultEntrypoint 同值）：作业跑完即销毁沙箱，入口进程只是执行面的载体。
//   - Budget.MaxMemory → resourceLimits.memory（字节计数字符串）；
//     Budget.WallClock → execd 命令 timeout（毫秒）+ 沙箱 TTL 兜底 + 客户端
//     墙钟收场。**单位三处不同**（沙箱 TTL 秒、命令毫秒、预算 time.Duration），
//     转换只在本文件做，wire 层只见线上契约单位。
package containerbackend

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// 缺省端点、TTL 与就绪轮询参数。
const (
	backendOpenSandboxID        = "opensandbox"
	openSandboxDefaultEndpoint  = "http://localhost:8080"
	openSandboxDefaultTTL       = 3600
	openSandboxMinTTL           = 60 // spec 下限：timeout 最小 60 秒
	openSandboxDefaultReadyWait = 60 * time.Second
	openSandboxDefaultPollEvery = 500 * time.Millisecond
	// openSandboxExecdPort execd 服务在沙箱内的端口（官方 SDK constants 同值）。
	openSandboxExecdPort = 44772
)

// keepAliveEntrypoint 保活形态的入口进程（与官方 SDK 的 DefaultEntrypoint
// 同值）：一步式沙箱经 execd 执行、会话驻留面（Docker 保活容器 / K8s 保活
// Pod，issue #66）经各自执行通道执行——入口进程都只是执行面的载体。
var keepAliveEntrypoint = []string{"tail", "-f", "/dev/null"}

// ErrOpenSandboxCall OpenSandbox 调用失败（创建 / 对账 / 执行 / 端点解析任一步）。
//
// 属于 backend.Result 注释里的「后端基础设施故障」：作业没跑起来，
// 修复对象是 OpenSandbox 服务侧（服务不可达 / 参数被拒 / 配额不足）。
var ErrOpenSandboxCall = errors.New("containerbackend: opensandbox 调用失败")

// OpenSandbox OpenSandbox 后端参考实现。
//
// 自报与兑现（判据按此判，实现按此兑现，缺一即登记门禁意义的说谎）：
//
//   - Isolation()：**部署形态相关的声明，由宿主签字**——OpenSandbox 部署在
//     Docker runtime 时是容器档（IsolationContainer），部署在 Firecracker
//     Fast Sandbox 时是虚机档（IsolationVM）。缺省按弱的容器档自报：漏报
//     得到的是「更少被选中」，不是「更强豁免」；显式 WithOpenSandboxIsolation
//     提档是宿主对其部署形态的承诺。
//   - Egress()：仅在「禁网装配（WithOpenSandboxEgressDeny）+ 出站探测装配
//     （WithOpenSandboxEgressProbe）」**两者齐备**时才报 EgressDenied；缺任何
//     一半降级为 EgressUnrestricted（fail-closed，与 K8sJob 声明面门禁同一条
//     纪律）。禁网兑现 = 创建时下发 defaultAction=deny 的 networkPolicy +
//     读回校验 + 探测实测（fsb 不回报 enforcementMode——数据面证明只能靠
//     探测，不能靠策略读回）。
//   - Capable：内存兜得住（resourceLimits.memory 硬顶），输出截断与逐调用
//     计数兜不住——如实自报 false，不占便宜。
//   - 挂载一律过 MountPolicy 白名单（缺省拒绝一切挂载，fail-closed）——
//     挂载面的凭据泄露与隔离承诺无关，两份既有实现同一条纪律（issue #187）。
type OpenSandbox struct {
	id         string
	endpoint   string // lifecycle 基址（scheme://host:port，不带 /v1）
	apiKey     string
	client     *http.Client
	mounts     MountPolicy
	isolation  backend.Isolation
	egressDeny bool
	probe      []string          // 出站探测 argv（空 = 未装配）
	limits     map[string]string // resourceLimits 基底（memory 可被预算覆盖）
	ttl        int               // 沙箱超时秒（缺省 3600；作业墙钟会把它抬高）
	readyWait  time.Duration     // execd 就绪等待上限（缺省 60s）
	pollEvery  time.Duration     // 就绪轮询间隔（缺省 500ms）
}

// OpenSandboxOption OpenSandbox 实现的装配项。
type OpenSandboxOption func(*OpenSandbox)

// WithOpenSandboxEndpoint 覆盖 lifecycle 基址（http://host:port 或
// https://host:port；不带 /v1 后缀）。测试以 httptest 端点注入假服务。
func WithOpenSandboxEndpoint(raw string) OpenSandboxOption {
	return func(o *OpenSandbox) { o.endpoint = strings.TrimRight(raw, "/") }
}

// WithOpenSandboxAPIKey 装配 API Key（OPEN-SANDBOX-API-KEY 请求头）。
// 空 = 不带鉴权头（本地无鉴权部署 / httptest 假服务）。
func WithOpenSandboxAPIKey(key string) OpenSandboxOption {
	return func(o *OpenSandbox) { o.apiKey = key }
}

// WithOpenSandboxID 覆盖后端标识（多套 OpenSandbox 部署并存时区分登记）。
func WithOpenSandboxID(id string) OpenSandboxOption {
	return func(o *OpenSandbox) { o.id = id }
}

// WithOpenSandboxIsolation 声明本部署**能强制**的隔离档位（宿主签字项）。
//
// 只接受 IsolationContainer（Docker runtime）与 IsolationVM（Firecracker
// Fast Sandbox）；其他档位在 Exec 首步拒绝——本实现不兑现 none/process 档，
// 听任声明就是档位表说谎。
func WithOpenSandboxIsolation(l backend.Isolation) OpenSandboxOption {
	return func(o *OpenSandbox) { o.isolation = l }
}

// WithOpenSandboxMountPolicy 装配挂载白名单（issue #187）。缺省（不装配）=
// 拒绝一切挂载——判据与含义见 MountPolicy。
func WithOpenSandboxMountPolicy(p MountPolicy) OpenSandboxOption {
	return func(o *OpenSandbox) { o.mounts = p }
}

// WithOpenSandboxEgressDeny 装配禁网面：每个沙箱创建时下发
// defaultAction=deny 的 networkPolicy 并读回校验（见 opensandboxegress.go）。
//
// 开关只管「策略装配」；Egress() 报 EgressDenied 还差出站探测那一半
// （WithOpenSandboxEgressProbe）——声明面门禁，缺一半按兜不住自报。
func WithOpenSandboxEgressDeny(enabled bool) OpenSandboxOption {
	return func(o *OpenSandbox) { o.egressDeny = enabled }
}

// WithOpenSandboxEgressProbe 装配出站探测命令（argv 形态，由宿主注入）。
//
// 探测命令的约定（与 K8sEgressProbe 同一约定，本后端只解释退出码）：
//
//	exit 0  = 出站尝试失败（连接被阻断）⇒ 禁网实测成立，作业放行；
//	exit ≠0 = 连上外部 或 探测自身不可判 ⇒ 作业被拒（fail-closed）。
//
// 不可判也算失败是刻意的：探测命令跑不起来（镜像缺工具、拼错命令）与
// 「连上了」同样无法证明禁网，一律 fail-closed。
func WithOpenSandboxEgressProbe(argv []string) OpenSandboxOption {
	return func(o *OpenSandbox) { o.probe = append([]string(nil), argv...) }
}

// WithOpenSandboxResourceLimits 覆盖 resourceLimits 基底（k8s 资源量词表，
// 如 {"cpu":"500m","memory":"512Mi"}）。Budget.MaxMemory > 0 时 memory 项
// 被预算覆盖（预算是作业级承诺，优先于装配基底）。
func WithOpenSandboxResourceLimits(limits map[string]string) OpenSandboxOption {
	return func(o *OpenSandbox) {
		o.limits = make(map[string]string, len(limits))
		for k, v := range limits {
			o.limits[k] = v
		}
	}
}

// WithOpenSandboxTimeout 覆盖沙箱 TTL（秒，缺省 3600）。沙箱 TTL 是泄漏
// 兜底，不是作业预算——作业墙钟（Budget.WallClock）更大时取大者，
// 保证 TTL 永远不裁掉一个预算内的合法作业。
func WithOpenSandboxTimeout(sec int) OpenSandboxOption {
	return func(o *OpenSandbox) { o.ttl = sec }
}

// WithOpenSandboxReadyWait 覆盖执行面就绪等待上限（缺省 60s）：异步供给
// 形态下「创建成功」≠「execd 已就绪」，就绪探测在此之前一直重试。
func WithOpenSandboxReadyWait(d time.Duration) OpenSandboxOption {
	return func(o *OpenSandbox) { o.readyWait = d }
}

// NewOpenSandbox 构造 OpenSandbox 后端（缺省连 http://localhost:8080，
// 与 OpenSandbox 服务的缺省端点一致）。
func NewOpenSandbox(opts ...OpenSandboxOption) *OpenSandbox {
	o := &OpenSandbox{
		id:        backendOpenSandboxID,
		endpoint:  openSandboxDefaultEndpoint,
		isolation: backend.IsolationContainer,
		limits:    map[string]string{"cpu": "1", "memory": "2Gi"}, // 与官方 SDK 缺省同值
		ttl:       openSandboxDefaultTTL,
		readyWait: openSandboxDefaultReadyWait,
		pollEvery: openSandboxDefaultPollEvery,
		client:    &http.Client{},
	}
	for _, opt := range opts {
		opt(o)
	}
	// 轮询间隔必须为正：retry.Poll 对非正间隔当场 panic（省掉忙轮询），
	// 构造期归一，不让非法值流到轮询面。
	if o.pollEvery <= 0 {
		o.pollEvery = openSandboxDefaultPollEvery
	}
	return o
}

func (o *OpenSandbox) ID() string { return o.id }

// Isolation 部署形态相关的隔离声明（见类型注释：宿主签字项，缺省容器档）。
func (o *OpenSandbox) Isolation() backend.Isolation { return o.isolation }

// Egress 声明面门禁：禁网装配 + 探测装配两者齐备才报禁网档，缺一半按
// 兜不住自报（fail-closed——漏声明得到的是「不被选中」，不是「被误信」）。
func (o *OpenSandbox) Egress() sandbox.EgressMode {
	if o.egressDeny && len(o.probe) > 0 {
		return sandbox.EgressDenied
	}
	return sandbox.EgressUnrestricted
}

// Capable 内存兜得住（resourceLimits.memory 硬顶）；输出截断与逐调用计数
// 兜不住——如实自报 false，不占便宜。
func (o *OpenSandbox) Capable(b sandbox.Budget) bool {
	return b.MaxMemory > 0 && b.MaxBytes == 0 && b.MaxCalls == 0
}

// Exec 执行一次作业：对账/创建沙箱 → 等 execd 就绪 → 禁网校验 → 执行命令
// → 收流 → 清理。
//
// 步骤契约：
//
//   - 作业要求兜内存 ⇒ resourceLimits.memory 以预算字节数下发（Capable 承诺
//     的兑现点）；
//   - 出站禁网装配 ⇒ 创建时下发 deny-all networkPolicy + 读回校验 + 探测
//     实测（Egress 承诺的兑现点）；
//   - 挂载一律过 MountPolicy 白名单，不满足即创建阶段拒绝（ErrMountDenied，
//     先于任何服务调用）；
//   - Budget.WallClock > 0 ⇒ 命令 timeout（毫秒）下发给 execd，客户端墙钟
//     到点收流收场——超时不是「再等等」，是预算的强制面；被预算终止的作业
//     返回 Result{OK=false}（作业没跑完是它的失败，不是服务的故障）；
//   - 作业跑完（无论成败）都销毁沙箱；清理失败不掩盖主结果。
func (o *OpenSandbox) Exec(ctx context.Context, j backend.Job) (backend.Result, error) {
	if err := j.Validate(); err != nil {
		return backend.Result{}, errors.New("containerbackend: " + err.Error())
	}
	if len(j.Args) == 0 {
		return backend.Result{}, errors.New("containerbackend: OpenSandbox 后端不接受空 Args——" +
			"镜像缺省入口在 OpenSandbox 契约里无从得知，请把完整命令写进 Args")
	}
	if o.isolation != backend.IsolationContainer && o.isolation != backend.IsolationVM {
		return backend.Result{}, errors.New("containerbackend: OpenSandbox 只兑现 container/vm 档，" +
			"当前声明 " + strconv.Itoa(int(o.isolation)) + " 不在可兑现范围内")
	}
	if err := o.checkMounts(j); err != nil {
		return backend.Result{}, err
	}
	env := osbEnvMap(j.Env)

	sandboxID, reused, err := o.ensureSandbox(ctx, j, env)
	if err != nil {
		return backend.Result{}, err
	}
	defer func() {
		cctx, cancel := async.DetachedWithTimeout(ctx, 10*time.Second)
		defer cancel()
		_ = o.deleteSandbox(cctx, sandboxID) // 清理失败不掩盖主结果
	}()

	execdURL, headers, err := o.waitReady(ctx, sandboxID)
	if err != nil {
		return backend.Result{}, err
	}

	detail := map[string]any{"sandbox_id": sandboxID}
	if reused {
		detail["reused"] = true
	}
	if o.egressDeny {
		if err := o.verifyEgress(ctx, sandboxID, execdURL, headers); err != nil {
			return backend.Result{}, err
		}
		detail["egress_verified"] = len(o.probe) > 0
	}

	runCtx := ctx
	if j.Budget.WallClock > 0 {
		var cancel context.CancelCauseFunc
		runCtx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		watcherDone := make(chan struct{})
		deadline := j.Budget.WallClock
		// 墙钟到点主动收场（走 GoSafeLabeled：带任务归属标签）。沙箱销毁在
		// 本方法 defer 里，销毁即命令终止——不另设中断调用。
		async.GoSafeLabeled("containerbackend.opensandbox_wallclock", func() {
			defer close(watcherDone)
			t := time.NewTimer(deadline)
			defer t.Stop()
			select {
			case <-t.C:
				cancel(errWallClock)
			case <-runCtx.Done():
			}
		})
		defer func() { cancel(errWallClock); <-watcherDone }() // 收口：确保 watcher 停下
	}

	run, err := o.runCommand(runCtx, execdURL, headers, osbCommandBody{
		Argv:    j.Args,
		Cwd:     j.WorkDir,
		Env:     env,
		Timeout: j.Budget.WallClock.Milliseconds(),
	})
	if err != nil {
		// 墙钟到点 ⇒ 预算被强制兑现（作业没跑完是作业的失败）；
		// 其余执行错误才是服务侧故障。
		if errors.Is(context.Cause(runCtx), errWallClock) {
			return backend.Result{
				OK:     false,
				Stderr: errWallClock.Error(),
				Detail: map[string]any{"budget_exceeded": "wall_clock"},
			}, nil
		}
		return backend.Result{}, err
	}
	if run.commandTimeout {
		// execd 服务端墙钟到点（ename=CommandTimeout）：与客户端收场同判。
		run.ok = false
		if run.stderr != "" {
			run.stderr += "\n"
		}
		run.stderr += errWallClock.Error()
		detail["budget_exceeded"] = "wall_clock"
	}
	return backend.Result{
		OK:       run.ok,
		ExitCode: run.exitCode,
		Stdout:   run.stdout,
		Stderr:   run.stderr,
		Detail:   detail,
	}, nil
}

// ensureSandbox 执行标识对账先于创建：命中即复用既有沙箱，不发第二次创建。
//
// 边界（如实声明，与 K8sJob 形态的差异）：本机制兑现到「同一标识同时只有一份
// 沙箱在跑、创建请求不重复发」。命令级的「至多一次」在 OpenSandbox 契约里
// 无从兑现——命令结果只存在于 SSE 流，响应丢失后无从回读，沙箱对象不承载
// 命令终态（K8s Job 对象承载，故那边能「等既有作业的终态、不重跑」）；对账
// 命中时本实现在既有沙箱上执行命令。跨进程的终态结果持久化与副作用去重归
// 宿主与 SideEffect 台账。
func (o *OpenSandbox) ensureSandbox(ctx context.Context, j backend.Job, env map[string]string) (string, bool, error) {
	if j.ExecutionID != "" {
		hit, found, err := o.findLiveByExecutionID(ctx, j.ExecutionID)
		if err != nil {
			return "", false, errors.Wrap(ErrOpenSandboxCall,
				"containerbackend: 对账查询失败，拒绝创建（无法确认同标识沙箱是否已存在）: "+err.Error())
		}
		if found {
			return hit, true, nil
		}
	}
	id, err := o.createSandbox(ctx, j, env)
	if err != nil {
		return "", false, err
	}
	return id, false, nil
}

// checkMounts 挂载判据闸：任何一条不满足即在创建阶段拒绝（先于服务调用）。
func (o *OpenSandbox) checkMounts(j backend.Job) error {
	for _, m := range j.Mounts {
		if err := o.mounts.check(m); err != nil {
			return errors.Wrap(ErrMountDenied, err.Error())
		}
	}
	return nil
}

// osbEnvMap 把 K=V 白名单摊成 map（同键后者覆盖前者，与进程环境的常见语义
// 一致；Job.Validate 已保证 K=V 形态与键非空）。
func osbEnvMap(env []string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	m := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		m[k] = v
	}
	return m
}
