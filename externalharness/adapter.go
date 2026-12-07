// Package externalharness 外部 Coding Harness（Codex / Claude Code / OpenCode /
// 通用 CLI）的执行装配面：把宿主的 Adapter 接到 kernel `delegate.Executor` 契约上。
//
// 生命周期: Experimental（v0.11.0 定级）——本包仍会改、删、拆，不承诺任何
// 兼容，升级风险自负；定级理由见 api-lifecycle.yaml。
//
// # 边界
//
//   - **不进入 agentloop**：外部 Harness 与原生 Loop 是不同执行模型，只共享
//     Run / Event / Cancellation 语义（ADR-0010），本包不把 Harness 塞进回合制。
//   - **传输与协议归 Adapter**：命令怎么拼、stdout 怎么解析、会话怎么续接，
//     全部由 Adapter 决定；本包只做进程托管、结果归并与契约校验。
//   - **判据不另写**：执行身份、结果三轴、未知态语义全部来自 kernel
//     `delegate`；本包不定义第二套状态词表。
//
// # 安全缺省
//
//   - argv 直传，不经 shell；环境走 procx 白名单（宿主显式声明的键 + 基础集），
//     绝不全量继承宿主环境；
//   - 进程组托管：超时/取消 TERM 整组，宽限后 SIGKILL（procx 单源）；
//   - stdout/stderr 有采集上限，截断事实结构化透出——截断不得冒充完整成功。
//
// # 首批 Adapter
//
//   - `NewCLI`：通用 CLI 骨架（版本/健康探测、能力与续跑声明、Build/Parse 注入）；
//   - `NewCodex`：`codex exec --json` 的协议适配（JSONL 事件、`--output-schema`、
//     线程/会话标识、用量存在性；续跑通过 Constraints 的 `external_session=` 传入）。
//
// Claude Code / OpenCode 的真实二进制与协议适配仍待后续切片；未安装/未验证前
// 不提供纸面支持。
package externalharness

import (
	"context"
	"time"

	"github.com/yi-nology/goagent-kernel/delegate"
)

// Invocation 一次外部执行的装配规格。
//
// 这是 Adapter 与 Executor 之间唯一的传输面：Adapter 决定跑什么、怎么跑，
// Executor 负责真的跑、并把进程事实（超时/取消/截断）覆盖到结果上。
type Invocation struct {
	// Argv 可执行 + 参数（argv 直传，无 shell、无注入面）。
	Argv []string
	// Dir 工作目录（空 = 继承当前进程）。
	Dir string
	// Env 子进程环境白名单：按名从当前进程透传；含 "=" 的项按 KEY=VALUE 字面。
	// Executor 不信任仓库内容给出的环境变量——Adapter 必须显式列出。
	Env []string
	// Timeout 单次执行超时（0 = procx 缺省 10 分钟）。
	Timeout time.Duration
	// MaxStdout stdout 采集上限（字节；0 = procx 缺省 8MB）。
	MaxStdout int
	// Session 外部会话标识（首次为空；续跑由宿主带入）。
	Session delegate.ExternalSessionID
	// ExecutionID 本次委派身份（Executor 从 delegate.ExecutionRef 填入；容器
	// Runner 可据此派生稳定资源名/幂等键）。
	ExecutionID string
}

// RunOutput 一次进程执行的结构化事实。
//
// Adapter 的 Parse 只解释自己的输出协议；超时/取消/截断是**进程事实**，
// 由 Executor 覆盖到结果上，不允许 Adapter 用「解析成功」把它们抹掉。
type RunOutput struct {
	Stdout          string
	Stderr          string
	ExitCode        int
	TimedOut        bool
	Cancelled       bool
	StdoutTruncated bool
	StderrTruncated bool
	Duration        time.Duration
}

// Truncated 报告任一输出流是否发生截断。
func (r RunOutput) Truncated() bool {
	return r.StdoutTruncated || r.StderrTruncated
}

// Adapter 一个外部 Harness 的装配面。
//
// 实现只描述「怎么跑、输出怎么读」；执行身份、进程托管、超时/取消/截断的
// 归并全部由 Executor 负责。
type Adapter interface {
	// ID Harness 标识（留痕与能力矩阵用）。
	ID() string
	// Version 探测 Harness 版本（不可用返回错误，不伪造）。
	Version(ctx context.Context) (string, error)
	// Health 健康检查（二进制存在 / 可执行 / 版本可解析）。
	Health(ctx context.Context) error
	// Offer 声明能力面（与 kernel delegate.Route 同一份宿主词表）。
	Offer() delegate.Offer
	// ResumePolicy 声明续跑策略；不支持必须显式声明。
	ResumePolicy() delegate.ResumePolicy
	// Invocation 构造一次执行。
	//
	// 会话续跑由宿主按 Adapter 的 ResumePolicy 决定：续跑时用同一个
	// ExecutionID、新的 Attempt 重新 Start，Adapter 从自身配置/请求约束
	// 取回 ExternalSessionID。首期不把会话作为 Executor 入参——那会让
	// 「续跑」看起来像执行器自动行为，而它实际是宿主决策。
	Invocation(ctx context.Context, req delegate.Request) (Invocation, error)
	// Parse 把进程结果解析成回执与结果。
	//
	// 返回 error 表示输出不可解析（Executor 会按进程事实合成失败结果）；
	// 返回的 Result 仍必须通过 delegate.Result.Validate——那由 Executor 校验，
	// 校验失败视为 Adapter 违约（返回 error，不静默放行）。
	Parse(inv Invocation, run RunOutput) (delegate.Receipt, delegate.Result, error)
}
