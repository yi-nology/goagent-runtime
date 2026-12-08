// dockersession.go —— Docker 后端的会话驻留面（issue #66）：容器驻留。
//
// # 形态：容器活，环境就活
//
// 一步式 Exec 是「作业即容器、跑完即销毁」；驻留形态把这两件事拆开：
// Create 起一个**保活容器**（入口进程 tail -f /dev/null，与 OpenSandbox
// 的缺省入口同值），Exec 经引擎的 exec 子资源进同一容器执行，Destroy 删
// 容器。工作目录、已安装依赖、进程内状态随容器存活跨调用延续——这是
// 「docker exec 复用容器」的本义。
//
// # 与一步式的判据对齐
//
//   - 隔离与出站自报**原样继承**：驻留容器与一步式作业同一张创建表
//     （network=none、Memory 上限、Binds 过 MountPolicy）——会话不许比
//     一步式更宽，Isolation()/Egress() 的自报对会话同样成立；
//   - ExecutionID 幂等对账复用现有机制：确定性派生容器名（与 K8s 同一张
//     sanitize + 散列表，前缀区分形态）+ execution-id 标签核对，活容器
//     命中即复用；
//   - TTL 沿用 OpenSandbox 沙箱 TTL 形状（缺省 3600s、下限 60s、可装配
//     覆盖；泄漏兜底不是预算）。**边界如实声明**：Docker Engine 没有原生
//     TTL，本实现的兜底是进程内 reaper（Create 时武装，Destroy 时解除）
//     ——宿主进程崩溃后 reaper 随进程消失，容器泄漏要靠引擎侧的宿主运维
//     （docker rm）或更高层的对账兜底。这是引擎契约的事实，不假装覆盖。
package containerbackend

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-kernel/backend"
)

// WithDockerSessionTTL 装配驻留容器的 TTL（泄漏兜底，不是预算）。缺省
// 3600s；低于 60s 的装配值在 Create 时抬到下限（sessionTTLFor 的钳形，
// 沿用 OpenSandbox 沙箱 TTL 的形状常量）。
func WithDockerSessionTTL(d time.Duration) DockerOption {
	return func(x *Docker) { x.sessionTTL = d }
}

// dockerContainerState 引擎 inspect 的容器切片（活态 + 标签 + 身份）。
type dockerContainerState struct {
	ID      string // 容器 ID（按 ID 收尾更安全：不按名字误删后来者）
	Running bool
	Started bool // 曾被启动过（引擎 StartedAt 非零）——「建了没启动」与「跑完了」的分界
	Labels  map[string]string
}

// Create 实现会话驻留面（容器驻留，见文件头）。
//
// 步骤契约：
//
//   - spec 校验与挂载白名单先于任何引擎调用（与一步式同一闸）；
//   - ExecutionID 非空 ⇒ 对账先于创建：按派生名 inspect，活容器且标签
//     相符 ⇒ 复用（不发创建请求）；同名但标签不符 ⇒ 拒绝（别人的容器，
//     绝不动）；同名终态容器 ⇒ 属主核验通过（标签相符）后清理重建；
//     inspect 查询失败 ⇒ 拒绝创建（fail-closed，无法确认是否已存在）；
//   - 创建即起保活容器：入口进程与网络/内存/挂载面同一步式创建表；
//     启动失败即回收容器（不留半截会话）；
//   - Create 返回即武装 TTL reaper（泄漏兜底；Destroy 解除）。
func (d *Docker) Create(ctx context.Context, spec SessionSpec) (Session, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if err := d.checkMounts(jobFromSpec(spec)); err != nil {
		return nil, err
	}
	ttl := sessionTTLFor(int(d.sessionTTL / time.Second))

	name := sessionContainerName(spec.ExecutionID)
	if spec.ExecutionID != "" {
		live, err := d.reconcileSessionContainer(ctx, name, spec.ExecutionID)
		if err != nil {
			return nil, err // 对账失败 / 别人的容器：拒绝（fail-closed）
		}
		if live {
			// 命中：容器按名寻址（引擎的名字解析对 exec / remove 同样生效），
			// reaper 不再武装——既有容器的 TTL 归属原创建者，本侧重复武装
			// 只会把兜底翻倍。
			return &dockerSession{d: d, containerID: name, ttl: time.Duration(ttl) * time.Second, kind: "container"}, nil
		}
	}
	id, err := d.createSessionContainer(ctx, name, spec)
	if err != nil {
		return nil, err
	}
	if err := d.start(ctx, id); err != nil {
		// 启动失败：不留半截会话（回收失败不掩盖主错——reaper/TTL 兜底）。
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = d.remove(cctx, id)
		return nil, err
	}
	s := &dockerSession{d: d, containerID: id, ttl: time.Duration(ttl) * time.Second, kind: "container"}
	s.armTTLReaper()
	return s, nil
}

// jobFromSpec 会话声明 → 一步式作业形状（只为了复用挂载判据的已有闸；
// 两面的镜像/预算/挂载字段语义一致）。
func jobFromSpec(spec SessionSpec) backend.Job {
	return backend.Job{
		Image:   spec.Image,
		Env:     spec.Env,
		Mounts:  spec.Mounts,
		WorkDir: spec.WorkDir,
		Budget:  spec.Budget,
	}
}

// sessionContainerName 会话标识 → 引擎容器名。ExecutionID 非空 = 确定性
// 派生（sessionStableName，与 K8s 会话 Pod 共用同一张派生表）；空 = 纳秒
// 随机名（非幂等路径，与一步式 create 的命名同形）。
func sessionContainerName(executionID string) string {
	if executionID == "" {
		return "gak-sess-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return sessionStableName(executionID)
}

// reconcileSessionContainer 对账先于创建（Docker 落法）：按派生名 inspect。
//
//   - 404 = 没有同标识容器 ⇒ 照常创建；
//   - 活容器且 execution-id 标签相符 ⇒ 命中复用（true）；
//   - 终态容器且标签相符 ⇒ 属主核验通过，清理后重建（false）；
//   - 标签不符 ⇒ 拒绝（可能是宿主自己的同名容器，绝不动）；
//   - 查询失败 ⇒ 拒绝创建（fail-closed：无法确认同标识会话是否已存在）。
func (d *Docker) reconcileSessionContainer(ctx context.Context, name, executionID string) (bool, error) {
	st, found, err := d.inspectByName(ctx, name)
	if err != nil {
		return false, errors.Wrap(ErrEngineCall,
			"containerbackend: 会话对账查询失败，拒绝创建（无法确认同标识容器是否已存在）: "+err.Error())
	}
	if !found {
		return false, nil
	}
	if err := containerOwnedBy(name, st.Labels, executionID); err != nil {
		return false, err
	}
	if st.Running {
		return true, nil
	}
	// 终态且确属本标识：清理重建（一步式的对账语义是「等终态」，会话的
	// 语义是「要活环境」——垂死对象清掉，给宿主一个活会话）。
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := d.remove(cctx, name); err != nil {
		return false, errors.Wrap(ErrEngineCall,
			"containerbackend: 对账命中终态同名容器但清理失败，拒绝重建（避免与引擎回收竞态）: "+err.Error())
	}
	return false, nil
}

// inspectByName 按名（或 ID）inspect 容器：404 = 不存在。
func (d *Docker) inspectByName(ctx context.Context, name string) (dockerContainerState, bool, error) {
	resp, err := d.engineRequest(ctx, http.MethodGet, "/containers/"+url.PathEscape(name)+"/json", nil, nil)
	if err != nil {
		return dockerContainerState{}, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return dockerContainerState{}, false, nil
	}
	if err := expectOK(resp); err != nil {
		return dockerContainerState{}, false, err
	}
	var s struct {
		ID    string `json:"Id"`
		State struct {
			Running   bool   `json:"Running"`
			StartedAt string `json:"StartedAt"`
		} `json:"State"`
		Config struct {
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return dockerContainerState{}, false, errors.Wrap(ErrEngineCall, "containerbackend: 解析容器状态应答失败: "+err.Error())
	}
	return dockerContainerState{
		ID:      s.ID,
		Running: s.State.Running,
		Started: startedAt(s.State.StartedAt),
		Labels:  s.Config.Labels,
	}, true, nil
}

// createSessionContainer 创建保活容器（不启动——启动在 Create 主流程）。
//
// 创建表与一步式同一张（network=none / Memory / Binds）；差异：入口进程
// 钉成保活形态（Entrypoint 整体钉——镜像自己的入口点在驻留形态里不是
// 载体），名字确定性（幂等对账的绑定点），标签骑 execution-id。
func (d *Docker) createSessionContainer(ctx context.Context, name string, spec SessionSpec) (string, error) {
	var body createBody
	body.Image = spec.Image
	body.Entrypoint = append([]string(nil), keepAliveEntrypoint...) // 保活形态：与 OpenSandbox 缺省入口同值
	body.Env = spec.Env
	body.WorkingDir = spec.WorkDir
	if spec.ExecutionID != "" {
		body.Labels = map[string]string{executionIDLabel: spec.ExecutionID} // 幂等对账的认人点
	}
	for _, m := range spec.Mounts {
		bind := m.Source + ":" + m.Target
		if m.ReadOnly {
			bind += ":ro"
		}
		body.HostConfig.Binds = append(body.HostConfig.Binds, bind)
	}
	body.HostConfig.Memory = spec.Budget.MaxMemory
	body.HostConfig.NetworkMode = dockerNetworkModeNone // Egress()=denied 对会话同样成立：驻留容器也断网

	q := url.Values{"name": {name}}
	resp, err := d.engineRequest(ctx, http.MethodPost, "/containers/create", body, q)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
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
		return "", errors.Wrap(ErrEngineCall, "containerbackend: 引擎拒绝创建会话容器: "+created.Error)
	}
	return created.ID, nil
}

// dockerSession 驻留会话句柄（容器驻留）。
type dockerSession struct {
	d           *Docker
	containerID string
	ttl         time.Duration
	kind        string

	mu     sync.Mutex
	closed bool
	stop   chan struct{} // reaper 收口（Create 时武装）
}

func (s *dockerSession) ID() string { return s.containerID }

// Exec 在驻留容器内执行一次调用：create exec → start（hijack 流）→ 收流
// → inspect 退出码。
//
// 步骤契约：
//
//   - argv 直进 exec 实例（不经 shell，与一步式的 argv 纪律同表）；
//   - 调用级 Env/WorkDir 覆盖会话缺省（引擎 exec 实例的对应字段）；
//   - 墙钟到点 ⇒ 客户端收流收场（Result{OK=false, budget_exceeded}）。
//     **边界如实声明**：引擎没有逐 exec 进程的中断面，客户端收场后服务端
//     进程可能仍在跑（容器活着它就活着）——预算的强制强度与一步式的
//     「SIGKILL 容器」不同：驻留形态不能杀容器（杀了环境就没了），收场
//     落在「不再等待、不再采信」；进程级预算请调用方在 argv 里自管
//     （如 {"bash","-lc","timeout 10 …"}）；
//   - 流结束但 exec 实例仍在跑（罕见竞态）= 不可判，按基础设施故障拒绝。
func (s *dockerSession) Exec(ctx context.Context, call SessionCall) (backend.Result, error) {
	if err := aliveCtx(ctx); err != nil {
		return backend.Result{}, err
	}
	if err := call.Validate(); err != nil {
		return backend.Result{}, err
	}
	s.mu.Lock()
	if s.closed {
		id := s.containerID
		s.mu.Unlock()
		return backend.Result{}, errors.Wrap(ErrSessionClosed,
			fmt.Sprintf("containerbackend: 会话 %s 已销毁", id))
	}
	id := s.containerID
	s.mu.Unlock()

	execID, err := s.d.createExec(ctx, id, call)
	if err != nil {
		return backend.Result{}, err
	}
	stream, err := s.d.startExec(ctx, execID)
	if err != nil {
		return backend.Result{}, err
	}

	// watcher **总是**挂（issue #122）：hijack 连接的读侧不随 ctx 取消传
	// 播 ⇒ 调用方取消时必须由 watcher 显式关流让读侧醒，否则 Exec 挂死到
	// **远端进程自己退出**为止。墙钟 == 0 时不设定时器、只听 Done——
	// 原来「没有墙钟就没有 watcher」⇒ 取消完全无效（无限期挂死）。
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	watcherDone := make(chan struct{})
	deadline := call.Budget.WallClock
	// 收流收场（走 GoSafeLabeled：带任务归属标签）。
	async.GoSafeLabeled("containerbackend.dockersession_wallclock", func() {
		defer close(watcherDone)
		var timer *time.Timer
		var tick <-chan time.Time
		if deadline > 0 {
			timer = time.NewTimer(deadline)
			defer timer.Stop()
			tick = timer.C
		}
		select {
		case <-tick:
			// 墙钟到点：先取消再关流——读侧醒来即见已定案的判据（cancel
			// 与 close 之间的竞态会误判成传输故障——一步式 K8s 路径的同款实录）。
			cancel(errWallClock)
			_ = stream.Close()
		case <-runCtx.Done():
			// 调用方取消：判据已由上游 ctx 定案（取消），这里只负责把取消
			// **传到流**（关流让读侧醒）——不重新定案（重新定案会与 close
			// 的竞态误判成传输故障）。
			_ = stream.Close()
		}
	})
	defer func() { cancel(errWallClock); <-watcherDone }() // 收口：确保 watcher 停下

	stdout, stderr, readErr := readExecStream(runCtx, stream)
	state, inspectErr := s.d.inspectExec(ctx, execID)

	switch {
	case errors.Is(context.Cause(runCtx), errWallClock):
		// 预算收场：调用没跑完是它的失败，不是引擎故障。已收到的输出原样
		// 带回（客户端可能早于服务端进程退出），预算标记进 Detail。
		if stderr != "" {
			stderr += "\n"
		}
		stderr += errWallClock.Error()
		detail := sessionDetail(s.kind, id, call.CallID)
		detail["budget_exceeded"] = "wall_clock"
		return backend.Result{OK: false, Stdout: stdout, Stderr: stderr, Detail: detail}, nil
	case runCtx.Err() != nil:
		// 调用方取消（issue #122）：判据已定（取消），不是传输故障、也不是
		// 「终态不可判」——收场走取消，让上层按取消归类（externalharness
		// 的「取消由执行器收场」承诺对容器后端成立）。已收到的输出原样带回。
		return backend.Result{Stdout: stdout, Stderr: stderr, ExitCode: -1},
			errors.Wrap(runCtx.Err(), "containerbackend: 会话调用被调用方中止（取消/截止）")
	case readErr != nil:
		return backend.Result{}, readErr // 流断且非正常结束：终态不可判，基础设施故障
	case inspectErr != nil:
		return backend.Result{}, inspectErr
	case state.Running:
		return backend.Result{}, errors.Wrap(ErrEngineCall,
			"containerbackend: exec 流已结束但实例仍在运行——调用终态不可判（基础设施故障）")
	}
	return backend.Result{
		OK:       state.ExitCode == 0,
		ExitCode: state.ExitCode,
		Stdout:   stdout,
		Stderr:   stderr,
		Detail:   sessionDetail(s.kind, id, call.CallID),
	}, nil
}

// Destroy 删除驻留容器（幂等：本进程已销毁 ⇒ nil；引擎侧已不在（404）⇒
// 亦按幂等成功处理）。Destroy 同时解除 TTL reaper。
func (s *dockerSession) Destroy(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.stop != nil {
		close(s.stop) // 解除 reaper（TTL 不再兜底——显式销毁已兑现）
		s.stop = nil
	}
	id, d := s.containerID, s.d
	s.mu.Unlock()

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	resp, err := d.engineRequest(cctx, http.MethodDelete, "/containers/"+id, nil, url.Values{"force": {"true"}})
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil // 已被引擎侧收场（TTL / 运维）：幂等成功
	}
	return expectOK(resp)
}

// armTTLReaper 武装泄漏兜底：TTL 到点且会话仍未显式销毁 ⇒ 强删容器。
//
// reaper 是**兜底不是预算**（session.go 的纪律 3）：它不区分容器里是否
// 还有在途调用——TTL 到点即收场，宿主要更长的会话就装配更大的 TTL。
func (s *dockerSession) armTTLReaper() {
	stop := make(chan struct{})
	s.mu.Lock()
	s.stop = stop
	s.mu.Unlock()
	d, id, ttl := s.d, s.containerID, s.ttl
	async.GoSafeLabeled("containerbackend.dockersession_reaper", func() {
		t := time.NewTimer(ttl)
		defer t.Stop()
		select {
		case <-t.C:
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// 兜底清理失败无处上报（会话句柄可能已被宿主丢弃）——引擎侧状态为准。
			_ = d.remove(cctx, id)
		case <-stop:
		}
	})
}
