package runtime_test

// workflow_test.go —— Workflow Facade 的验收判据（runtime#182）。
//
// 对照 issue §4：
//   - 一个构造函数跑通「定义图 → 执行 → 挂起 → 审批恢复 → 产物绑定 →
//     观测读面」全程（三存储形态同一 API）；
//   - 同 runID 并发入口默认被串行化（并发用例）；
//   - 现有构造面零回归（Loop 面不动，本文件只新增）；
//   - 显式降级可查（Report）。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yi-nology/goagent-kernel/contract"

	"github.com/yi-nology/goagent-runtime/pgstore"
	"github.com/yi-nology/goagent-runtime/runtime"
	"github.com/yi-nology/goagent-runtime/workflow"
)

// facadeGraph 最小挂起图：prep → approve（人工闸）→ after。
func facadeGraph(t *testing.T, afterCalls *atomic.Int32) *workflow.Graph {
	t.Helper()
	g, err := workflow.NewGraph(
		workflow.ScriptNode("prep", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"x": workflow.String("1")}, nil
		}),
		workflow.GateNode("approve", workflow.Gate{Prompt: "请审批"}),
		workflow.ScriptNode("after", func(context.Context, workflow.Input) (workflow.Values, error) {
			if afterCalls != nil {
				afterCalls.Add(1)
			}
			return workflow.Values{"final": workflow.String("done")}, nil
		}, workflow.WithDependsOn("approve")),
	)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	return g
}

// facadeBackend 一种形态（skip = 环境不满足，显式跳过写明起法）。
type facadeBackend struct {
	name    string
	backend runtime.WorkflowBackend
	skip    bool
}

// facadeBackends 三形态（PG 无 DSN 显式 skip；起法写明）。
func facadeBackends(t *testing.T) []facadeBackend {
	pg := facadeBackend{name: "pg", skip: true}
	if dsn := os.Getenv("GAK_PGREF_DSN"); dsn != "" {
		pg = facadeBackend{name: "pg", backend: runtime.WorkflowPG(dsn, facadePGSchema(t, dsn))}
	}
	return []facadeBackend{
		{name: "memory", backend: runtime.WorkflowMemory()},
		{name: "sqlite", backend: runtime.WorkflowSQLite(filepath.Join(t.TempDir(), "facade.db"))},
		pg,
	}
}

// facadePGSchema 独立 schema（隔离：用例互不串味；用毕即删）。
func facadePGSchema(t *testing.T, dsn string) string {
	t.Helper()
	admin, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer admin.Close()
	schema, err := pgstore.NewSchema(context.Background(), admin)
	if err != nil {
		t.Fatalf("建 schema 失败: %v", err)
	}
	t.Cleanup(func() {
		a2, err2 := pgxpool.New(context.Background(), dsn)
		if err2 == nil {
			defer a2.Close()
			_ = pgstore.DropSchema(context.Background(), a2, schema)
		}
	})
	return schema
}

// isErrRunTaken 所有权拒绝的可判原因（errors.Is 判定）。
func isErrRunTaken(err error) bool { return errors.Is(err, workflow.ErrRunTaken) }

// keep fmt referenced（会话 id 生成）；不参与断言。
var _ = fmt.Sprintf

// TestWorkflowFacadeFullJourney 一个构造函数跑通全程（验收 §4.1）：
// 定义图 → 执行 → 挂起 → 审批恢复 → 观测读面；三存储形态同一 API。
func TestWorkflowFacadeFullJourney(t *testing.T) {
	for _, b := range facadeBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			if b.skip {
				t.Skipf("GAK_PGREF_DSN 未设置：PG 形态需要真实 PostgreSQL（不伪造结果）。" +
					"起法：GAK_PGREF_DSN=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable go test ./runtime/ -run TestWorkflowFacade")
			}
			ctx := context.Background()
			var afterCalls atomic.Int32
			wf, err := runtime.NewWorkflow(runtime.WorkflowConfig{Backend: b.backend})
			if err != nil {
				t.Fatalf("装配 facade 失败: %v", err)
			}
			defer wf.Close()

			// 观测读面：订阅总线收事件（同一构造出口给观测）。
			evCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			evCh, stopSub := wf.Bus().Subscribe(evCtx)
			defer stopSub()

			app, err := wf.Bind(facadeGraph(t, &afterCalls))
			if err != nil {
				t.Fatalf("Bind 失败: %v", err)
			}

			res, err := app.Run(ctx, "facade-1", workflow.Values{"seed": workflow.String("x")})
			if err != nil || res.Status != contract.StatusWaitingApproval {
				t.Fatalf("挂起应是正常结果: res=%+v err=%v", res, err)
			}
			token := res.PendingToken

			res, err = app.Resume(ctx, "facade-1", token, true, []byte("ok"))
			if err != nil || res.Status != contract.StatusSucceeded {
				t.Fatalf("审批恢复应走通: res=%+v err=%v", res, err)
			}
			if afterCalls.Load() != 1 {
				t.Fatalf("after 节点应执行恰一次: %d", afterCalls.Load())
			}

			// 终态读面。
			st, serr := app.Status(ctx, "facade-1")
			if serr != nil || st.Status != contract.StatusSucceeded {
				t.Fatalf("终态读取不对: %+v err=%v", st, serr)
			}
			// 事件读面：总线应广播过挂起与终局（workflow_gate_pending /
			// workflow_run_finished）。
			seen := map[string]bool{}
			deadline := time.After(2 * time.Second)
			for !seen["workflow_gate_pending"] || !seen["workflow_run_finished"] {
				select {
				case ev := <-evCh:
					seen[ev.Type] = true
				case <-deadline:
					t.Fatalf("事件读面缺失: gate_pending=%v run_finished=%v",
						seen["workflow_gate_pending"], seen["workflow_run_finished"])
				}
			}
		})
	}
}

// TestWorkflowFacadeOwnershipByDefault 并发入口默认被串行化（验收 §4.2）：
// 持有者占住慢节点期间，同 runID 的第二入口拿 ErrRunTaken；释放后成功。
func TestWorkflowFacadeOwnershipByDefault(t *testing.T) {
	ctx := context.Background()
	entered := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32
	g, err := workflow.NewGraph(
		workflow.ScriptNode("slow", func(_ context.Context, _ workflow.Input) (workflow.Values, error) {
			if runs.Add(1) == 1 {
				close(entered)
				<-release
			}
			return workflow.Values{"v": workflow.String("ok")}, nil
		}),
	)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	wf, err := runtime.NewWorkflow(runtime.WorkflowConfig{})
	if err != nil {
		t.Fatalf("装配失败: %v", err)
	}
	defer wf.Close()
	if want := "ownership=on（进程内闸，TTL 5m0s）"; wf.Report() != want {
		t.Fatalf("默认装配报告不对: %q (want %q)", wf.Report(), want)
	}
	app, err := wf.Bind(g)
	if err != nil {
		t.Fatalf("Bind 失败: %v", err)
	}

	type outcome struct {
		res *workflow.Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := app.Run(ctx, "facade-own-1", nil)
		done <- outcome{res, err}
	}()
	<-entered

	if _, err := app.Run(ctx, "facade-own-1", nil); !isErrRunTaken(err) {
		t.Fatalf("并发入口应被所有权闸拒绝: %v", err)
	}
	close(release)
	out := <-done
	if out.err != nil || out.res.Status != contract.StatusSucceeded {
		t.Fatalf("持有者入口应成功: res=%+v err=%v", out.res, out.err)
	}
}

// TestWorkflowFacadeExplicitDegradation 显式降级可查：关闭所有权后 Report
// 写明、并发入口不再被闸拒绝（降级是宿主的有意识动作，不是默认）。
func TestWorkflowFacadeExplicitDegradation(t *testing.T) {
	ctx := context.Background()
	g, err := workflow.NewGraph(
		workflow.ScriptNode("a", func(context.Context, workflow.Input) (workflow.Values, error) {
			return workflow.Values{"v": workflow.String("ok")}, nil
		}),
	)
	if err != nil {
		t.Fatalf("建图失败: %v", err)
	}
	wf, err := runtime.NewWorkflow(runtime.WorkflowConfig{OwnershipDisabled: true})
	if err != nil {
		t.Fatalf("装配失败: %v", err)
	}
	defer wf.Close()
	if wf.Report() != "ownership=disabled（宿主自证串行化）" {
		t.Fatalf("降级报告不对: %q", wf.Report())
	}
	app, err := wf.Bind(g)
	if err != nil {
		t.Fatalf("Bind 失败: %v", err)
	}
	if _, err := app.Run(ctx, "facade-deg-1", nil); err != nil {
		t.Fatalf("降级形态应直通执行: %v", err)
	}
}

// TestWorkflowFacadeAssemblyGuards 装配期校验：SQLite 缺路径 / PG 缺 DSN /
// 未知形态类别，fail fast。
func TestWorkflowFacadeAssemblyGuards(t *testing.T) {
	if _, err := runtime.NewWorkflow(runtime.WorkflowConfig{Backend: runtime.WorkflowSQLite("")}); err == nil {
		t.Fatal("SQLite 缺路径应报错")
	}
	if _, err := runtime.NewWorkflow(runtime.WorkflowConfig{Backend: runtime.WorkflowPG("", "s")}); err == nil {
		t.Fatal("PG 缺 DSN 应报错")
	}
	if _, err := runtime.NewWorkflow(runtime.WorkflowConfig{Backend: runtime.WorkflowBackend{Kind: "redis"}}); err == nil {
		t.Fatal("未知形态类别应报错（不静默回落内存）")
	}
}
