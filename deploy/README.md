# deploy/ —— cluster 多副本的 Kubernetes 部署参考实现（runtime#180）

> **参考实现，非能力包**（沿 `examples/worker-runtime` 口径）：机制面在
> cluster 包里（认领/租约/接管/排空判据全部来自 kernel taskboard，本目录
> 不复制任何判据）。这里给的是「这套正确机制在 k8s 上怎么部署」的样例——
> 节点进程 = `examples/cluster-k8s`（SIGTERM ⇒ CloseGraceful 排空、探针、
> 伸缩信号面），清单是 Deployment / StatefulSet / PDB / HPA。

## 1. 与 CloseGraceful 的对接（三处，判据在 cluster/cluster.go）

| 清单项 | 对接点 | 失效形态（为什么必须这么配） |
|---|---|---|
| `terminationGracePeriodSeconds: 90` ≥ `GAK_DRAIN_BUDGET`(60s) + 收场余量 | SIGTERM → 停认领 → 在途自然收场；预算耗尽节点**如实退出非 0** | 预算 ≥ 宽限期会被 SIGKILL 硬杀——「不为凑数硬杀」的底线由配置余量保证 |
| `/readyz` 排空开始翻 503 + `preStop sleep 5` | Service 摘流先于在途收场 | 不摘流就收场：排空窗口还有新连接进来（会话提交给正在退出的副本） |
| `pdb.yaml minAvailable: 1` | 缩容/节点维护时不把接活能力一次性抽干 | 全体同时排空：在途任务悬空等接管（接管语义兜底，但延迟与重做是浪费） |

## 2. kind 验证（已验证 2026-12-09，kind v0.33.0，kind-config 3 节点）

```bash
kind create cluster --config deploy/kind-config.yaml --name gak-deploy
kubectl create namespace gak
docker build -f deploy/Dockerfile -t gak-cluster-k8s:dev .
kind load docker-image gak-cluster-k8s:dev --name gak-deploy
kubectl apply -f deploy/postgres.yaml
kubectl wait --for=condition=ready pod -l app=pg -n gak --timeout=120s
kubectl apply -f deploy/cluster-node.yaml -f deploy/pdb.yaml
kubectl wait --for=condition=ready pod -l app=gak-cluster -n gak --timeout=120s
# 滚动更新不丢在途任务：重启滚动，观察旧副本排空（readyz 503 → 终止）：
kubectl rollout restart deploy/gak-cluster -n gak
kubectl rollout status deploy/gak-cluster -n gak
# 缩容走 graceful：副本 2→1，被缩副本 readyz 503 → 在途收场 → 退出 0
kubectl scale deploy/gak-cluster --replicas=1 -n gak
kind delete cluster --name gak-deploy
```

### 2.1 实测记录（2026-12-09，全程在本仓 feat/180-k8s-deploy 分支代码上）

| 步骤 | 结果 | 备注 |
|---|---|---|
| 并发首发（2 副本同时起进程，`GAK_SCHEMA` 指向**不存在**的 schema） | ✅ 零重启，schema 被自动建出 | 首轮实测抓出两个真缺陷并修复：① 并发 `EnsureSchema` 撞 PG 并发 DDL（`pg_type` 唯一索引冲突 23505，一副本 crash 重启）⇒ pgstore 加 schema 级咨询锁（`pg_advisory_xact_lock`，锁内建表）；② 自定义 schema 无人预建 ⇒ `3F000 no schema has been selected` ⇒ `EnsureSchema` 改为**缺 schema 就地补建**（幂等，锁内）。两条均有真 PG 回归用例（`pgstore.TestEnsureSchemaConcurrentFirstBoot`，8 路并发全成） |
| 探针 | ✅ `/healthz`=ok、`/readyz`=ok、`/metrics-lite`=`{"ready_tasks":0}` | in-pod wget 直测 |
| `rollout restart` | ✅ 滚动完成，无挂死 | 旧副本排空后新副本就绪 |
| `scale 2→1` | ✅ 被缩副本秒级排空退出 | 零在途时排空瞬时完成；期间剩余副本持续 ready |
| **readyz 排空翻转** | ✅ 外部轮询捕到 `HTTP/1.1 503 Service Unavailable` | `kill -TERM 1` 后 200ms 级轮询窗口内捕获——「排空开始摘流」的声明有直接观测 |
| HPA 清单 | ✅ 对象被接受（TARGETS `<unknown>`） | 无 metrics 管线时 `<unknown>` 是预期；真实伸缩要接宿主 custom metrics（§3） |

**复跑口径**：`GAK_SCHEMA` 用一个不存在的名字即可复验「并发首发」（两个副本
谁先拿到咨询锁谁建 schema + 表，另一路等锁后全部 `IF NOT EXISTS` 命中）。

### 2.2 非 kind 真实集群复验（外部补充，2026-12-10）

在独立的 ARM64 三节点 k3s v1.37.2 集群（非 kind，临时命名空间，事后清理）
复验清单形态与宽限期量纲：

| 项 | 结果 | 备注 |
|---|---|---|
| schema（`kubectl apply --dry-run=server`） | ✅ `cluster-node.yaml` / `pdb.yaml` / `hpa.yaml` / `postgres.yaml` 全部被 API server 接受 | 真 API server 的 schema + admission 面（kind 之外的第二形态） |
| 滚动更新（stand-in 承载同款 `terminationGracePeriodSeconds: 90` / `preStop: sleep 5` / 应用侧 60s 排空） | ✅ 新副本 ~5s 内 Ready；旧副本走完 preStop + 60s 排空后 ~75s 自然退出 | 缺省 30s 宽限会在 30s 处 SIGKILL——`tgps ≥ 排空预算 + 余量` 在真集群兑现 |
| 缩容 2→1（同上 stand-in） | ✅ 被缩副本走完整 graceful 路径（~71s 自然退出），无 SIGKILL 截断 | 应用侧无在途时排空预算仍应走完（示例进程固定 sleep 模拟预算耗尽路径） |

**运维观察**：`kubectl rollout status` 在新副本 Ready 即报完成，**旧副本排空在
后台继续**（本次实测 5s 报完成、旧副本 75s 才退净）——验收「滚动不丢在途」不能
只看 rollout status，要同时盯 Terminating 副本的退净时间与宽限期上限。

**未覆盖（沿用 §2.1 边界并收窄）**：应用级 `CloseGraceful` 在真 Pod 内与 PG 的
租约接管未在本环境复验（需真实镜像 + 集群内 PG；判据本体已有单测与 PG 集成
覆盖）；PDB 驱逐闸与 HPA 真实伸缩未验（需 node drain / custom metrics adapter，
避免波及共享集群）。

## 3. 伸缩信号（HPA custom metrics 样例：hpa.yaml）

| 信号 | 取数 | 口径 |
|---|---|---|
| `gak_ready_tasks`（扩缩主信号） | `/metrics-lite`：任务板**可领数**（open + 过期 claimed，活持有不算） | 队列深度 ÷ 副本数 ≈ 每副本待领；target AverageValue=5（样例值，宿主按吞吐定标） |
| InFlight / 认领等待时长 | cluster 事件面（session.result / 认领事件）投影 | 认领等待上涨 = 副本不足的先行信号（深度还没涨、延迟先涨） |

**缩容纪律**：HPA 缩容必须走 graceful——`stabilizationWindowSeconds` 给
排空留窗口；k8s 发 SIGTERM 后节点停认领、在途收场，任务不悬空（认领租约
由其余副本接管兜底）。**不为凑数硬杀**：`terminationGracePeriodSeconds`
不小于 `GAK_DRAIN_BUDGET` + 余量。

## 4. 按能力派发样例（节点池 ↔ RemoteConfig 能力/Labels）

执行机能力匹配判据在 kernel runner.Match（#86 单源），k8s 侧的映射约定：

| k8s 侧 | RemoteConfig 侧 | 说明 |
|---|---|---|
| 节点 label `gak.pool=gpu` | `RemoteConfig.Labels: ["pool:gpu"]` | 节点池标签原样映射成执行机 Label（开放键，判据不解释语义） |
| GPU Device Plugin 容量 | `Capabilities: ["cuda"]` | 能力键与匹配判据共用宿主词表（#86），不是节点 label 的复制 |
| taint `gak.dedicated=team-a:NoSchedule` | 租户作用域（`Task.Tenant` + 租户配额，runtime#179） | 专用节点的隔离意图走租户维度，不走能力匹配 |

样例 Deployment 的节点不声明能力（全部接单）；远程执行机形态（独立
Deployment 按节点池展开）把上表映射接进 RemoteConfig 即可——接待缝在
`cluster/machine.go`（能力自报与心跳同源）。

## 5. 定级与边界

- 参考实现非能力包（api-lifecycle 已登记 examples/cluster-k8s，Experimental）；
- 不做 Operator/CRD、不做集群自动搭建、不替代 containerbackend 的 k8s
  沙箱后端（那是执行沙箱面，本目录是 worker 部署面——两个不同面）；
- 生产部署把示例的 stub 模型换成宿主供应商适配，其余零改动。
