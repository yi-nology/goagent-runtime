// Package containerbackend 任务式执行后端的**容器参考实现**（issue #109 的示例半边）。
//
// 生命周期: Experimental（v0.9.0 定级基线）——随契约与真实引擎形态演进，不承诺兼容（定级理由见 api-lifecycle.yaml，规则见 docs/api-compat.md）。
//
// # 为什么它是示例而不是内核包
//
// 内核 `backend` 只给契约与判据；把容器引擎的接法写进内核，等于把部署形态
// 焊进内核依赖面（与 pgstore 的分工同构：**宿主抄它，不 import 它**）。三份实现：
//
//   - Docker（docker.go）：逐字实现 `backend.Backend`，走 Docker Engine
//     HTTP API（unix socket 或 TCP），**零第三方依赖**（stdlib net/http）——
//     不引 Docker 客户端库，与内核「依赖面窄」的既有优势同一条纪律；
//   - Kubernetes Job（k8sjob.go）：同一张映射表落到 batch/v1 Job，走
//     kube-apiserver HTTP API（stdlib net/http + in-cluster token/CA），
//     同样**不引 client-go**；Namespace / ServiceAccount / TTL 可配，
//     Egress=denied 以逐作业 NetworkPolicy 兑现，状态对账按 conditions
//     映射 Result（对账给不出结论时显式 unknown，不谎报成功）；
//   - OpenSandbox（opensandbox.go）：沙箱服务形态（lifecycle+execd+逐沙箱
//     出站策略），stdlib net/http 不引官方 SDK；映射与边界见该文件包头。
//
// 三份实现还各自兑现**可选的会话驻留面**（issue #66，session.go 定契约，
// Experimental since v0.11.0）：`Create(Spec) → Exec(call) → Destroy` 的
// 分立生命周期，与一步式 Exec 并存、不改变既有判据语义。驻留形态各自适配：
// Docker=保活容器（exec 子资源进同一容器，dockersession.go）、K8s=保活 Pod
// （apiserver exec 子资源 + websocket v4 通道，k8sjobsession.go）、
// OpenSandbox=原生沙箱会话（opensandboxsession.go）；ExecutionID 幂等对账
// 复用现有机制，驻留对象 TTL 沿用 OpenSandbox 沙箱 TTL 形状。
//
// # 接线方式（宿主视角）
//
// 本包实现 `github.com/yi-nology/goagent-kernel/backend.Backend`；宿主把它
// （或自己照抄的实现）登记进 backend.Registry，再按 backend.Spec 解析执行方：
//
//	var reg backend.Registry
//	_ = reg.Register(containerbackend.NewDocker())  // 容器隔离档（network=none）
//	_ = reg.Register(containerbackend.NewK8sJob())  // 集群内可用时：容器隔离档（NetworkPolicy）
//	_ = reg.Register(containerbackend.NewOpenSandbox()) // 沙箱服务档（容器/虚机，宿主签字）
//	_ = reg.Register(backend.NewInline())           // 进程内兜底档
//	b, err := reg.Resolve(backend.Spec{
//	    MinIsolation: backend.IsolationContainer,
//	    Egress:       sandbox.EgressDenied,   // 三份实现分别以 network=none / NetworkPolicy / deny-all 策略兑现
//	    Budget:       sandbox.Budget{MaxMemory: 256 << 20},
//	})
//	res, err := b.Exec(ctx, backend.Job{Image: "registry.example/app@sha256:…", ...})
//
// README 的「执行后端」一节有同样的接线说明与升级边界。
//
// # 平台边界（挂载面，issue #135）
//
// 本包的三份实现都面向 **Linux 引擎**；挂载白名单（MountPolicy）的判据是
// POSIX 语义（绝对路径 + 两端不含「:」）。**Windows 宿主不支持挂载**：
// 盘符路径（"C:\data"）必然命中「:」一票拒绝 ⇒ Windows 宿主上的挂载
// 整体不可用。这是 fail-closed 的正确结果（判据不动，不引入 filepath
// 改造——那等于宣布支持 Windows 挂载），但边界必须声明出来：错误文案在
// Windows 宿主上会点明「平台不支持」，静态声明见 MountPolicy 注释。
package containerbackend

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// ErrEngineCall Docker Engine 调用失败（创建 / 启动 / 等待 / 读取任一步失败）。
//
// 属于 backend.Result 注释里说的「后端基础设施故障」：作业没跑起来，
// 修复对象是引擎侧（引擎不可达 / 镜像不存在 / 参数被拒）。
var ErrEngineCall = errors.New("containerbackend: docker engine 调用失败")

// ErrMountDenied 挂载被 MountPolicy 拒绝（来源不在白名单 / 读写档未放开 /
// 形态不合法）。属于「作业声明违反安全策略」：创建阶段响亮拒绝，不降级执行。
var ErrMountDenied = errors.New("containerbackend: 挂载被安全策略拒绝")

// 缺省的 Engine socket 与 API 版本前缀。
const (
	defaultSocket   = "/var/run/docker.sock"
	defaultAPIVer   = "v1.41"
	backendDockerID = "docker-engine"
)

// Docker Docker Engine 参考实现。
//
// 四条自报（判据按此判，实现按此兑现，缺一即登记门禁意义的说谎）：
//
//   - Isolation() = IsolationContainer：作业跑在容器边界内（namespace /
//     cgroup 由内核裁剪）；
//   - Egress() = EgressDenied：**每个**作业都以 network=none 启动——出站
//     被网络命名空间强制阻断，不是「设了一组环境变量」；
//   - Capable：内存兜得住（容器内存上限），输出截断兜不住（如实自报
//     false），逐调用计数对作业形态不存在（同样 false）；
//   - 墙钟经 context 截止兑现（超时杀容器，见 Exec）；
//   - 挂载一律过 MountPolicy 白名单（缺省拒绝一切挂载）——network=none 的
//     出站隔离不许被一个 bind 绕开（见 MountPolicy，issue #187）。
type Docker struct {
	id         string
	endpoint   string // 引擎 HTTP 端点（unix:// 前缀 = socket，否则按 URL 直连）
	apiVer     string
	client     *http.Client
	mounts     MountPolicy   // 挂载白名单（零值 = 空白名单 = 全拒，fail-closed）
	sessionTTL time.Duration // 会话驻留面的 TTL（泄漏兜底；0 = 缺省 3600s，dockersession.go）
}

// DockerOption Docker 实现的装配项。
type DockerOption func(*Docker)

// WithEndpoint 覆盖引擎端点（unix:///path/to.sock 或 http://host:port）。
// 测试以 httptest 端点注入假引擎。
func WithEndpoint(raw string) DockerOption {
	return func(d *Docker) { d.endpoint = raw }
}

// WithAPIVersion 覆盖 API 版本前缀（缺省 v1.41）。
func WithAPIVersion(v string) DockerOption {
	return func(d *Docker) { d.apiVer = v }
}

// WithID 覆盖后端标识（多套引擎并存时区分登记）。
func WithID(id string) DockerOption {
	return func(d *Docker) { d.id = id }
}

// WithMountPolicy 装配挂载白名单（issue #187）。缺省（不装配）= 拒绝一切
// 挂载——判据与含义见 MountPolicy。
func WithMountPolicy(p MountPolicy) DockerOption {
	return func(d *Docker) { d.mounts = p }
}

// NewDocker 构造 Docker Engine 后端（缺省走宿主的缺省 socket——见 defaultSocket）。
func NewDocker(opts ...DockerOption) *Docker {
	d := &Docker{
		id:       backendDockerID,
		endpoint: "unix://" + defaultSocket,
		apiVer:   defaultAPIVer,
	}
	for _, o := range opts {
		o(d)
	}
	d.client = engineClient(d.endpoint)
	return d
}

func (d *Docker) ID() string { return d.id }

// Isolation 容器档（见类型注释的自报四条）。
func (d *Docker) Isolation() backend.Isolation { return backend.IsolationContainer }

// Egress 每个作业 network=none 启动 ⇒ 能强制禁网档。
func (d *Docker) Egress() sandbox.EgressMode { return sandbox.EgressDenied }

// Capable 内存兜得住（容器内存上限）；输出截断与逐调用计数兜不住——
// 如实自报 false，不占便宜。
func (d *Docker) Capable(b sandbox.Budget) bool {
	return b.MaxMemory > 0 && b.MaxBytes == 0 && b.MaxCalls == 0
}

// createBody 引擎创建容器的请求体（只声明本实现用得到的字段；
// 其余字段按引擎缺省——参考实现不假装覆盖整张引擎 API 表）。
// Entrypoint 与 Labels 只由会话驻留面填写（dockersession.go：保活形态与
// execution-id 对账标签）；一步式作业留空 = 按镜像缺省入口执行、无标签。
type createBody struct {
	Image      string            `json:"Image"`
	Entrypoint []string          `json:"Entrypoint,omitempty"`
	Labels     map[string]string `json:"Labels,omitempty"`
	Cmd        []string          `json:"Cmd"`
	Env        []string          `json:"Env"`
	WorkingDir string            `json:"WorkingDir,omitempty"`
	HostConfig struct {
		Binds       []string `json:"Binds"`
		Memory      int64    `json:"Memory"`
		NetworkMode string   `json:"NetworkMode"`
	} `json:"HostConfig"`
}

// errWallClock 墙钟预算到点的内部标记（经 context.Cause 传递）。
var errWallClock = errors.New("containerbackend: 作业超出墙钟预算")

// Exec 执行一次作业：create → start → wait → inspect → logs → 清理。
//
// 步骤契约：
//
//   - 作业要求兜内存 ⇒ 容器以 Memory 上限启动（Capable 承诺的兑现点）；
//   - 出站一律 network=none（Egress 承诺的兑现点）；
//   - 挂载一律过 MountPolicy 白名单，不满足即创建阶段拒绝（ErrMountDenied，
//     先于任何引擎调用）——隔离承诺的兑现不许被一个 bind 绕开（issue #187）；
//   - Budget.WallClock > 0 ⇒ wait 挂截止，到点 SIGKILL——超时不是「再等等」，
//     是预算的强制面；被预算终止的作业返回 Result{OK=false}（作业没跑完
//     是它的失败，不是引擎的故障）；
//   - 作业跑完（无论成败）都读退出码与日志并清理容器；清理失败不掩盖
//     主结果（记进 Detail）。
//   - ExecutionID 非空 ⇒ 幂等键（issue #121）：确定性容器名 + 创建前对账
//   - execution-id 标签——「创建已发出但应答丢失」的重试接管既有容器，
//     不产生第二份作业；命中同名但标识不符 ⇒ 拒绝（绝不动别人的容器）。
func (d *Docker) Exec(ctx context.Context, j backend.Job) (backend.Result, error) {
	if err := j.Validate(); err != nil {
		return backend.Result{}, errors.New("containerbackend: " + err.Error())
	}
	if err := d.checkMounts(j); err != nil {
		return backend.Result{}, err
	}

	// 幂等键（issue #121）：ExecutionID 非空 ⇒ 确定性容器名 + 创建前对账；
	// 空 ⇒ 纳秒随机名（非幂等路径，契约已声明）。
	name := oneShotContainerName(j.ExecutionID)
	var owned *dockerContainerState
	reconciled := false
	if j.ExecutionID != "" {
		st, found, err := d.reconcileOneShotContainer(ctx, name, j.ExecutionID)
		if err != nil {
			return backend.Result{}, err
		}
		if found {
			owned, reconciled = &st, true
		}
	}

	id := name
	if owned == nil {
		created, err := d.create(ctx, j, name)
		if err != nil {
			if !errors.Is(err, errContainerNameConflict) {
				// 创建结果不明（传输失败 / 5xx）⇒ **不删容器**：它可能已被
				// 并发重试接管并启动，删了会砍掉在跑的作业——与 K8s 一步式的
				// uncertain 落点同一 fail-safe 姿态（孤儿由接管方收尾）。
				return backend.Result{}, err
			}
			// 409 = 对账与创建之间的竞态窗口：并发创建者先到了 ⇒ 补一次
			// 对账（归属复核后接管它），与 K8s 的 409 落点同一纪律。
			st, found, rerr := d.reconcileOneShotContainer(ctx, name, j.ExecutionID)
			if rerr != nil {
				return backend.Result{}, rerr
			}
			if !found {
				return backend.Result{}, errors.Wrap(ErrEngineCall,
					"containerbackend: 创建返回 409 但对账查不到同名容器，拒绝（无法确认归属，fail-closed）")
			}
			owned, reconciled = &st, true
		} else {
			id = created
		}
	}
	if owned != nil && owned.ID != "" {
		id = owned.ID // 接管既有容器：按容器 ID 收尾（不按名字误删后来者）
	}
	// 无论后续成败，容器都要清掉：留着的是「跑完的作业还占着名册」。
	// 删除归属：**对账命中方（重试者）负责收尾**——与 K8s 一步式对账路径
	// 同一口径（谁对账命中谁收场）。
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = d.remove(cctx, id)
	}()

	// 启动：新建的容器必启动；接管的既有容器按状态决定——原创建者在
	// 「创建应答丢失」时从没走到 start ⇒ 它还是惰性的，接管方启动它；
	// 已经启动过（在跑或已跑完）⇒ 不重复启动（引擎会回 304）。
	if owned == nil || !owned.Started {
		if err := d.start(ctx, id); err != nil {
			return backend.Result{}, err
		}
	}

	if j.Budget.WallClock > 0 {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		watcherDone := make(chan struct{})
		deadline := j.Budget.WallClock
		// 引擎 wait 是长轮询，墙钟到点主动收场（走 GoSafeLabeled：带任务归属标签）。
		async.GoSafeLabeled("containerbackend.docker_wallclock", func() {
			defer close(watcherDone)
			t := time.NewTimer(deadline)
			defer t.Stop()
			select {
			case <-t.C:
				_ = d.kill(context.WithoutCancel(ctx), id)
				cancel(errWallClock)
			case <-ctx.Done():
			}
		})
		defer func() { cancel(errWallClock); <-watcherDone }() // 收口：确保 watcher 停下
	}

	status, err := d.wait(ctx, id)
	if err != nil {
		// 墙钟到点 ⇒ 预算被强制兑现（作业没跑完是作业的失败）；
		// 其余等待错误才是引擎侧故障。
		if errors.Is(context.Cause(ctx), errWallClock) {
			// 超时前容器已产出的输出**要带回来**：容器已被 SIGKILL，但还在
			//（本函数返回才 remove）⇒ 日志读得到。丢了它，超时现场直接没了
			// ——会话面（dockersession）早就按「已收到的输出原样带回」兑现，
			// 同一判据不能两种兑现面（issue #131）。
			res := backend.Result{
				OK:     false,
				Stderr: errWallClock.Error(),
				Detail: mergeDetail(map[string]any{"budget_exceeded": "wall_clock"}, j.ExecutionID, reconciled),
			}
			// 读日志用脱离取消的 ctx：此刻 ctx 已被墙钟取消（不脱离 ⇒ 请求
			// 立刻失败，一行输出都拿不回来）。
			out, errOut, lerr := d.logs(context.WithoutCancel(ctx), id)
			if lerr != nil {
				// 回收失败不静默：写进 stderr——宿主要看得见「输出没拿回来」。
				res.Stderr = "containerbackend: 超时后回收容器输出失败: " + lerr.Error() + "\n" + res.Stderr
			} else {
				res.Stdout = out
				if errOut != "" {
					res.Stderr = errOut + "\n" + res.Stderr
				}
			}
			return res, nil
		}
		return backend.Result{}, err
	}
	stdout, stderr, err := d.logs(ctx, id)
	if err != nil {
		return backend.Result{}, err
	}
	res := backend.Result{
		OK:       status.ExitCode == 0 && !status.OOMKilled,
		ExitCode: status.ExitCode,
		Stdout:   stdout,
		Stderr:   stderr,
		// 幂等事实进明细（execution_id / reconciled）：宿主按键读，不按
		// 实现猜——与 K8s 一步式同一张表。
		Detail: mergeDetail(nil, j.ExecutionID, reconciled),
	}
	if status.OOMKilled {
		detail, _ := res.Detail.(map[string]any)
		if detail == nil {
			detail = map[string]any{}
		}
		detail["oom_killed"] = true
		res.Detail = detail
		if res.Stderr != "" {
			res.Stderr += "\n"
		}
		res.Stderr += "containerbackend: 容器因内存上限被引擎终止（oom_killed）"
	}
	return res, nil
}

// create 创建容器（不启动）。
//
// name 由调用方给（一步式作业名：ExecutionID 非空 ⇒ 确定性派生，issue
// #121）；ExecutionID 非空时容器打 execution-id 标签（对账的认人点）。
func (d *Docker) create(ctx context.Context, j backend.Job, name string) (string, error) {
	var body createBody
	body.Image = j.Image
	body.Cmd = j.Args
	body.Env = j.Env
	body.WorkingDir = j.WorkDir
	for _, m := range j.Mounts {
		bind := m.Source + ":" + m.Target
		if m.ReadOnly {
			bind += ":ro"
		}
		body.HostConfig.Binds = append(body.HostConfig.Binds, bind)
	}
	body.HostConfig.Memory = j.Budget.MaxMemory
	body.HostConfig.NetworkMode = dockerNetworkModeNone // Egress()=denied 的兑现点：每个作业都断网
	if j.ExecutionID != "" {
		body.Labels = map[string]string{executionIDLabel: j.ExecutionID} // 幂等对账的认人点
	}

	q := url.Values{"name": {name}}
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/create", body, q)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusConflict {
		// 容器名已被占：并发创建者先到了（对账与创建之间的竞态窗口）。
		return "", errContainerNameConflict
	}
	if err := expectOK(resp); err != nil {
		return "", err
	}
	var created struct {
		ID    string `json:"Id"`
		Error string `json:"message"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return "", errors.Wrap(ErrEngineCall, "containerbackend: 解析创建应答失败: "+err.Error())
	}
	if created.ID == "" {
		return "", errors.Wrap(ErrEngineCall, "containerbackend: 引擎拒绝创建容器: "+created.Error)
	}
	return created.ID, nil
}

// start 启动容器。
//
// 304 = 容器已在跑（引擎契约：already started）⇒ 幂等启动，不算错误
// （接管既有容器时可能与原创建者撞上，见 issue #121）。
func (d *Docker) start(ctx context.Context, id string) error {
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/"+id+"/start", nil, nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotModified {
		return nil
	}
	return expectOK(resp)
}

// waitStatus 引擎 wait / inspect 的退出状态切片。
type waitStatus struct {
	ExitCode  int
	OOMKilled bool
}

// wait 长轮询等容器退出。
func (d *Docker) wait(ctx context.Context, id string) (waitStatus, error) {
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/"+id+"/wait", nil, nil)
	if err != nil {
		return waitStatus{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := expectOK(resp); err != nil {
		return waitStatus{}, err
	}
	var w struct {
		StatusCode int `json:"StatusCode"`
		Error      struct {
			Message string `json:"Message"`
		} `json:"Error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&w); err != nil {
		return waitStatus{}, errors.Wrap(ErrEngineCall, "containerbackend: 解析等待应答失败: "+err.Error())
	}
	if msg := w.Error.Message; msg != "" {
		return waitStatus{}, errors.Wrap(ErrEngineCall, "containerbackend: 作业异常终止: "+msg)
	}
	insp, err := d.inspect(ctx, id)
	if err != nil {
		return waitStatus{ExitCode: w.StatusCode}, nil // inspect 失败不掩盖退出码
	}
	return insp, nil
}

// inspect 读容器状态（退出码 + OOM 标记）。
func (d *Docker) inspect(ctx context.Context, id string) (waitStatus, error) {
	resp, err := d.engineRequest(ctx, http.MethodGet, "/containers/"+id+"/json", nil, nil)
	if err != nil {
		return waitStatus{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := expectOK(resp); err != nil {
		return waitStatus{}, err
	}
	var s struct {
		State struct {
			ExitCode  int  `json:"ExitCode"`
			OOMKilled bool `json:"OOMKilled"`
		} `json:"State"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return waitStatus{}, errors.Wrap(ErrEngineCall, "containerbackend: 解析状态应答失败: "+err.Error())
	}
	return waitStatus{ExitCode: s.State.ExitCode, OOMKilled: s.State.OOMKilled}, nil
}

// kill 强杀容器（墙钟预算的兑现动作）。
func (d *Docker) kill(ctx context.Context, id string) error {
	q := url.Values{"signal": {"SIGKILL"}}
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/"+id+"/kill", nil, q)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return expectOK(resp)
}

// remove 清理容器（force：仍在跑也删）。
func (d *Docker) remove(ctx context.Context, id string) error {
	q := url.Values{"force": {"true"}}
	resp, err := d.engineRequest(ctx, http.MethodDelete, "/containers/"+id, nil, q)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return expectOK(resp)
}

// logs 读取并解复用容器日志（引擎非 TTY 形态是 8 字节帧头多路复用流）。
func (d *Docker) logs(ctx context.Context, id string) (string, string, error) {
	q := url.Values{"stdout": {"1"}, "stderr": {"1"}}
	resp, err := d.engineRequest(ctx, http.MethodGet, "/containers/"+id+"/logs", nil, q)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := expectOK(resp); err != nil {
		return "", "", err
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", "", errors.Wrap(ErrEngineCall, "containerbackend: 读取日志失败: "+err.Error())
	}
	stdout, stderr := demuxLogs(raw)
	return stdout, stderr, nil
}
