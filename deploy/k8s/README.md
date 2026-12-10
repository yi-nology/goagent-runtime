# deploy/k8s —— Kubernetes 部署形态参考（runtime#180）

> 参考实现，非能力包：宿主**抄它不 import 它**（与 containerbackend 的参考
> 实现定位同款，ADR-0006）。本目录的清单给出「cluster 多副本控制面 + 远程
> 执行机」的标准部署形态；凭证/域名/镜像等环境值全部占位（`placeholder`），
> 宿主按自己的组合根填。

## 清单

| 文件 | 形态 | 对接的机制 |
|---|---|---|
| [`cluster-deployment.yaml`](cluster-deployment.yaml) | 控制面多副本（共享 PG） | 认领 + 租约 + 接管代次（taskboard）；SIGTERM → `CloseGraceful` 在途自然收场 |
| [`worker-deployment.yaml`](worker-deployment.yaml) | 远程执行机（拉取式派发） | 注册/心跳（TTL 判离线）+ 类型化能力匹配（#86） |
| [`pdb.yaml`](pdb.yaml) | 两个形态的 PodDisruptionBudget | 缩容/驱逐不把可用副本打到租约接管窗口之下 |
| [`hpa.yaml`](hpa.yaml) | HPA 模板（custom metrics） | 伸缩信号 = 任务板可领深度 / InFlight / 认领等待时长（见下「伸缩信号」） |

## 生命周期对接（缩容必须走 graceful）

缩容不为凑数硬杀：`terminationGracePeriodSeconds` 必须 **> 租约 TTL**，让
`Cluster.CloseGraceful`（停认领 → 在途自然收场 → 超时回落取消并**如实报错**）
跑完。宿主 main 的最小接线：

```go
// SIGTERM → graceful 排空（伪代码骨架；判据在 cluster 包，宿主只接线）
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
go func() {
    <-ctx.Done()
    drain, cancel := context.WithTimeout(context.Background(), 55*time.Second)
    defer cancel()
    _ = clu.CloseGraceful(drain) // 在途自然收场；没排干净不许静默成成功
    stop()
}()
```

被缩副本的在途任务三选一收场：自然完成（优先）/ 租约到期被他副本接管 /
graceful 超时回落取消（任务回 open，等接管）。PDB 的 `minAvailable` 与
副本数配合，保证滚动更新期间任一时刻的可用副本 ≥ 接管窗口的安全下限。

## 伸缩信号（HPA custom metrics）

HPA 不盯 CPU：编排副本的伸缩依据是**队列深度与执行占用**，三者任一超阈值
即扩：

| 指标 | 含义 | 来源 |
|---|---|---|
| `goagent_board_claimable` | 任务板可领任务深度（List 过滤后） | 宿主侧读 Board 暴露 |
| `goagent_inflight` | 副本在途执行数 | 宿主侧计数暴露 |
| `goagent_claim_wait_ms` | 认领等待 p95 | 认领耗时直方图 |

指标名与采集**归宿主**（框架不绑 Prometheus）：宿主把上述读数接进自己的
metrics 面，HPA 按名取用；[`hpa.yaml`](hpa.yaml) 是接 custom metrics API 的
形态样例（` pods ` 指标类型 + target 值占位）。

## 能力标签 → 节点池映射（样例）

worker 的 `RemoteConfig.Labels`（中性开放键）承接节点池语义：节点池打
`pool=gpu` / `pool=arm64` 标签，worker 启动时以同值声明 Labels，控制面
`runner.Match` 按任务的 Requirements 过滤接单——判据在 kernel runner
（#86 已落），清单里只给声明形态。

## 验证口径（诚实边界）

- 本目录清单经**离线结构校验**（YAML 解析 + 形状断言：apiVersion/kind/name、
  terminationGracePeriodSeconds 与租约 TTL 的量纲、PDB minAvailable、HPA 三
  指标与伸缩上下界）——当日无可达集群，**schema 级校验与真集群实测未做**；
- issue #180 验收里的「kubectl schema/dry-run」「滚动更新不丢在途任务
  （graceful 收口断言）」「缩容触发 graceful 排空（真 PG 用例）」仍开放，
  待集群可达轮次补（判据本体 cluster.CloseGraceful 已有单测与 PG 判据覆盖）。
