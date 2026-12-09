// Package main —— cluster 多副本在 Kubernetes 上的**参考节点**（runtime#180）。
//
// 生命周期: Experimental（v0.16.0 定级）——本包仍会改、删、拆，不承诺任何
// 兼容，升级风险自负；定级理由见 api-lifecycle.yaml，分级规则见
// docs/api-compat.md。
//
// 它是**示例**不是能力包：机制面在 cluster 包里（认领/租约/接管/排空判据
// 全部来自 kernel taskboard），本目录只演示「这套正确机制在 k8s 上怎么部署」
// ——配套清单见 deploy/（Deployment / PDB / HPA / kind 验证记录）。
//
// 三件事（deploy/README.md 的验证判据都落在本文件的行为上）：
//
//  1. **SIGTERM ⇒ CloseGraceful 排空**：k8s 滚动更新/缩容发 SIGTERM，
//     本节点停认领新任务、在途自然收场（bounded ctx），排空完退出 0；
//     超过排空预算回落 Close（取消在途）并如实退出非 0——terminationGracePeriod
//     的余量要按最长会话留（deploy/README.md §3）。
//  2. **探针**：/healthz = 进程活着；/readyz = 集群已启动且认领环活着
//     （Readiness 决定滚动更新的节奏：排空中的旧副本 readyz 翻 false，
//     Service 摘流后再等在途收场）。
//  3. **伸缩信号**：/metrics-lite 暴露任务板可领数（HPA custom metrics 的
//     取数样例；缩容必须走 graceful，不为凑数硬杀）。
//
// 模型是**宿主注入面**：本示例用合成模型占位（演示部署形态，不演示模型接
// 入——真部署把 Model 换成宿主的供应商适配即可，其余零改动）。
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors"

	"github.com/yi-nology/goagent-runtime/chat"
	"github.com/yi-nology/goagent-runtime/cluster"
	"github.com/yi-nology/goagent-runtime/pipeline"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cluster-k8s:", err)
		os.Exit(1)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func run() error {
	dsn := os.Getenv("GAK_PGREF_DSN")
	if dsn == "" {
		return errors.New("GAK_PGREF_DSN 未设置（参考节点必须有共享 PG）")
	}
	schema := env("GAK_SCHEMA", "public")
	workersN := 2
	if n, perr := strconv.Atoi(env("GAK_WORKERS", "2")); perr == nil && n > 0 {
		workersN = n
	}
	drainBudget := env("GAK_DRAIN_BUDGET", "60s")
	listen := env("GAK_LISTEN", ":8080")

	c, err := cluster.New(context.Background(), cluster.Config{
		Model:        stubModel{}, // 宿主注入面：真部署换成供应商适配
		Tools:        []pipeline.Tool{},
		Workers:      workersN,
		Schema:       schema,
		PollInterval: 300 * time.Millisecond,
	}, dsn)
	if err != nil {
		return errors.Wrap(err, "装配 cluster 失败")
	}
	if err := c.Start(context.Background()); err != nil {
		return errors.Wrap(err, "启动 worker 池失败")
	}

	// 探针与伸缩信号面。
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		// 排空开始后翻 false：Service 摘流，等在途收场（SIGTERM 已发）。
		if draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("draining"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/metrics-lite", func(w http.ResponseWriter, _ *http.Request) {
		// HPA custom metrics 的取数样例：任务板可领数（open 且未被活持有）。
		depth, derr := readyDepth(c)
		if derr != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"board read failed"}`))
			return
		}
		fmt.Fprintf(w, `{"ready_tasks":%d}`, depth)
	})
	srv := &http.Server{Addr: listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	// 裸 goroutine 内 panic 无法被外层 recover（会杀进程）——走 async 门面
	//（goroutine 门禁判据同款）；探针面失败由 k8s 重启兜底。
	async.GoSafeLabeled("clusterk8s.probe", func() { _ = srv.ListenAndServe() })

	// SIGTERM ⇒ CloseGraceful（k8s 滚动更新/缩容的标准路径）。
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	draining.Store(true)

	budget, perr := time.ParseDuration(drainBudget)
	if perr != nil {
		budget = 60 * time.Second
	}
	gctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	gerr := c.CloseGraceful(gctx)
	_ = srv.Shutdown(context.Background())
	if gerr != nil {
		// 排空预算耗尽：如实退出非 0（k8s 记事件）——不静默成成功。
		fmt.Fprintln(os.Stderr, "cluster-k8s: graceful 排空未完成（超时回落取消语义）:", gerr)
		os.Exit(1)
	}
	return nil
}

// draining 排空标志（readyz 翻 false 的依据）。原子操作：HTTP handler
// goroutine 与信号处理主 goroutine 并发读写。
var draining atomic.Bool

// readyDepth 任务板可领数（HPA 伸缩信号的取数样例）。
func readyDepth(c *cluster.Cluster) (int, error) {
	tasks, err := c.Board().List(context.Background())
	if err != nil {
		return 0, err
	}
	n := 0
	now := time.Now()
	for _, t := range tasks {
		if t.State.Terminal() {
			continue
		}
		if t.State == "claimed" && t.Lease.Until.After(now) {
			continue // 活持有不算「可领」
		}
		n++
	}
	return n, nil
}

// stubModel 合成模型（部署形态演示占位；真部署换宿主适配）。
type stubModel struct{}

func (stubModel) Chat(_ context.Context, _ chat.ChatRequest) (chat.ChatResponse, error) {
	return chat.ChatResponse{Content: "stub"}, nil
}
