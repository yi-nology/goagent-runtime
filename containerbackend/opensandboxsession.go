// opensandboxsession.go —— OpenSandbox 后端的会话驻留面（issue #66）：原生会话。
//
// # 形态：沙箱本来就有生命周期 API——会话驻留是它的原生形态
//
// 一步式 Exec 把沙箱当一次性作业跑（创建 → 执行 → 立即销毁）；驻留形态
// 把「创建/销毁」还给宿主：Create 建沙箱（保活入口 + TTL 兜底一次到位），
// Exec 在同一沙箱上逐条跑命令（execd），Destroy 显式销毁。工作目录、已
// 安装依赖、沙箱内文件状态随沙箱存活跨调用延续——OpenSandbox 的沙箱对象
// 与本面的 Session 是一一对应，**没有任何形态折衷**。
//
// # 与一步式的判据对齐
//
//   - 隔离自报原样继承（部署形态相关的宿主签字项）；禁网路径同一套
//     （deny-all 策略下发 + 读回校验 + 探测实测，机制复用 opensandboxegress.go
//     全套）——校验在 Create 兑现一次，调用不再重跑探测（策略随沙箱存活，
//     TTL 内的会话共享一次校验结论；要更强的实测面就缩短会话）；
//   - ExecutionID 幂等对账复用现有机制：ensureSandbox → findLiveByExecutionID
//     （metadata 过滤）逐字同一条路；终态沙箱不算命中（与一步式同判）；
//   - TTL 沿用 OpenSandbox 沙箱 TTL 的**原形**：WithOpenSandboxTimeout 装配
//     的同一值就是会话 TTL（秒，缺省 3600、下限 60），创建请求体的 timeout
//     字段兑现——服务端强制收场，泄漏面天然有界，无需本侧 reaper。
//
// 生命周期: Experimental（v0.11.0 起，见 session.go 的定级说明）。
package containerbackend

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/oagentkit/guardx/sandbox"
	"github.com/yi-nology/goagent-kernel/backend"
)

// openSandboxSession 驻留会话句柄（沙箱驻留）。
//
// execdURL / headers 在 Create 的一次 waitReady 里解析并随会话持有（沙箱
// 端点在存活期内稳定）；Destroy 后句柄作废。
type openSandboxSession struct {
	o         *OpenSandbox
	sandboxID string
	execdURL  string
	headers   map[string]string

	mu     sync.Mutex
	closed bool
}

func (s *openSandboxSession) ID() string { return s.sandboxID }

// Create 实现会话驻留面（沙箱驻留，见文件头）。
//
// 步骤契约：
//
//   - spec 校验与挂载白名单先于任何服务调用（与一步式同一闸）；隔离档位
//     签字项同样在入口校验（container/vm 之外响亮拒绝）；
//   - ExecutionID 非空 ⇒ 对账先于创建（复用 ensureSandbox 的同一条路）；
//   - 创建结果分级复用一步式的同一套（4xx = 一定没建成；传输失败/5xx =
//     结果不明 ⇒ 不做清理猜测，留给对账兜底）；
//   - 创建成功即等 execd 就绪并解析端点（端点随会话持有）；就绪等待失败
//     ⇒ 销毁本次创建的沙箱（不留半截会话）并上抛；
//   - 禁网装配 ⇒ 读回校验 + 探测实测（fail-closed，与一步式同一判据）；
//     校验失败同样销毁沙箱再上抛。
func (o *OpenSandbox) Create(ctx context.Context, spec SessionSpec) (Session, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if o.isolation != backend.IsolationContainer && o.isolation != backend.IsolationVM {
		return nil, errors.New("containerbackend: OpenSandbox 只兑现 container/vm 档，" +
			"当前声明 " + strconv.Itoa(int(o.isolation)) + " 不在可兑现范围内")
	}
	if err := o.checkMounts(jobFromSpec(spec)); err != nil {
		return nil, err
	}
	env := osbEnvMap(spec.Env)

	// 创建期预算只带 MaxMemory（WallClock 属逐调用轴，见 SessionSpec.Budget
	// 注释——带进 ensureSandbox 会把 TTL 按一步式语义抬高，那是另一回事）。
	j := backend.Job{
		Image:       spec.Image,
		Env:         spec.Env,
		Mounts:      spec.Mounts,
		WorkDir:     spec.WorkDir,
		Budget:      backendBudgetMaxMemoryOnly(spec.Budget.MaxMemory),
		ExecutionID: spec.ExecutionID,
	}
	sandboxID, _, err := o.ensureSandbox(ctx, j, env)
	if err != nil {
		return nil, err
	}
	execdURL, headers, err := o.waitReady(ctx, sandboxID)
	if err != nil {
		o.destroyQuietly(ctx, sandboxID)
		return nil, err
	}
	if o.egressDeny {
		if verr := o.verifyEgress(ctx, sandboxID, execdURL, headers); verr != nil {
			o.destroyQuietly(ctx, sandboxID)
			return nil, verr
		}
	}
	return &openSandboxSession{o: o, sandboxID: sandboxID, execdURL: execdURL, headers: headers}, nil
}

// backendBudgetMaxMemoryOnly 只保留内存预算的构造器（逐调用墙钟不带进
// 创建路径——两个轴在会话面必须分得开）。
func backendBudgetMaxMemoryOnly(maxMemory int64) (b sandbox.Budget) {
	b.MaxMemory = maxMemory
	return b
}

// destroyQuietly 销毁失败不掩盖主错误（半截会话由沙箱 TTL 兜底收场）。
func (o *OpenSandbox) destroyQuietly(ctx context.Context, sandboxID string) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_ = o.deleteSandbox(cctx, sandboxID)
}

// Exec 在驻留沙箱内执行一次调用（execd 同一管道，命令体随调用下发）。
//
// 步骤契约：
//
//   - argv 直进 execd（不经 shell，与一步式同表）；调用级 Env/WorkDir 随
//     命令下发（会话环境在创建时注入沙箱，无需重复）；
//   - 命令 timeout（毫秒）随调用下发 = execd 的服务端墙钟；客户端墙钟
//     watcher 双保险（两路到点都落 Result{OK=false, budget_exceeded}，
//     与一步式同一判据）——会话沙箱不销毁，单条调用的超时收场不动环境；
//   - 流断无终态 = 基础设施故障（与一步式同一判据）；
//   - 沙箱被服务端 TTL 收场后调用 = execd 不可达 = 基础设施故障（会话没了，
//     宿主重建会话）。
func (s *openSandboxSession) Exec(ctx context.Context, call SessionCall) (backend.Result, error) {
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
			fmt.Sprintf("containerbackend: 会话 %s 已销毁", s.sandboxID))
	}
	s.mu.Unlock()

	runCtx := ctx
	if call.Budget.WallClock > 0 {
		var cancel context.CancelCauseFunc
		runCtx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		watcherDone := make(chan struct{})
		deadline := call.Budget.WallClock
		// 墙钟到点主动收场（走 GoSafe：本仓禁止裸 goroutine）。会话沙箱
		// 不销毁——收场的只是这一条调用。
		async.GoSafe(func() {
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

	run, err := s.o.runCommand(runCtx, s.execdURL, s.headers, osbCommandBody{
		Argv:    call.Args,
		Cwd:     call.WorkDir,
		Env:     osbEnvMap(call.Env),
		Timeout: call.Budget.WallClock.Milliseconds(),
	})
	if err != nil {
		if errors.Is(context.Cause(runCtx), errWallClock) {
			detail := sessionDetail("sandbox", s.sandboxID, call.CallID)
			detail["budget_exceeded"] = "wall_clock"
			return backend.Result{OK: false, Stderr: errWallClock.Error(), Detail: detail}, nil
		}
		return backend.Result{}, err
	}
	detail := sessionDetail("sandbox", s.sandboxID, call.CallID)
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

// Destroy 销毁驻留沙箱（幂等：本进程已销毁 ⇒ nil；服务端已不在（404）⇒
// 亦按幂等成功处理——deleteSandbox 的既有语义）。
func (s *openSandboxSession) Destroy(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	sandboxID, o := s.sandboxID, s.o
	s.mu.Unlock()

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return o.deleteSandbox(cctx, sandboxID)
}
