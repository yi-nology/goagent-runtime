---
title: 版本记录
---

# 版本记录

::: warning 本页由 `site/scripts/gen_reference_pages.mjs` 从仓内 `CHANGELOG.md` 投影生成，勿手改
版本 / 日期 / 主题投影自仓内 `CHANGELOG.md`（该文件由家族工具 `matrix-tools/scripts/gen_changelogs.py` 从 git 历史生成）；
逐版完整变更看仓内 `CHANGELOG.md`。
:::

| 版本 | 日期 | 主题 |
|---|---|---|
| `v0.21.5` | 2026-12-31 | 修复(pgstore)：归档载荷改走 JSON 编码转义 + 清理引入进度游标（#260 #261） |
| `v0.21.4` | 2026-12-22 | 修复：oekit v0.87/workflow v0.14 兼容——sse ctx-only/envx 严格报错/UnboundedConcurrency |
| `v0.21.3` | 2026-12-20 | 新增(deploy)：Kubernetes 部署形态参考——控制面多副本 + 远程执行机 + PDB + HPA（runtime#180） |
| `v0.21.2` | 2026-12-14 | 修复(ci)：kernel 契约面门禁的清单解析口径——注解里的包名不再算清单成员 |
| `v0.21.1` | 2026-12-13 | 修复(cluster)：Pending 读挂起态改走 Resume——竞争窗口下不再把空串用户消息写进会话（#235） |
| `v0.21.0` | 2026-12-12 | 新增(pgstore+sqliteadapter)：快照存储逐字保真 SchemaVersion，五个 StoreCAS 接入点接 sidetest.RunCAS（#229） |
| `v0.20.0` | 2026-12-12 | 新增(workflow/pipeline)：G① 状态写收编 statemachine 转移表 + pipeline Classify 收编（kernel v0.95.0 / #678 / #656-K） |
| `v0.19.0` | 2026-12-10 | 新增(externalharness)：真二进制验收矩阵 + 门禁（runtime#174） |
| `v0.18.0` | 2026-12-10 | 新增(deploy)：cluster 多副本的 Kubernetes 部署参考实现（runtime#180） |
| `v0.17.0` | 2026-12-09 | 新增(cluster)：租户维度限流、两级配额与租户公平消费（#179） |
| `v0.16.0` | 2026-12-09 | 新增(workflow)：滚动升级兼容矩阵成文 + 矩阵门禁入 CI |
| `v0.15.0` | 2026-12-09 | 新增(runtime)：升级 oekit/oagentkit/kernel v0.89.0 并深度演进结构与红利收编 |
| `v0.14.4` | 2026-12-08 | 修复(agents)：kernel 契约面清单随包面扩张修订 + 双向对账门禁（#137） |
| `v0.14.3` | 2026-12-08 | 修复(workflow)：runState 的并发声明与实现对齐——锁外只走锁保护读面（#128） |
| `v0.14.2` | 2026-12-08 | 修复(cluster)：等待起点按投递顺序排队——同会话并发投递不再拿到别人的结果 |
| `v0.14.1` | 2026-12-08 | 修复(agentloop)：恢复路径接上预算闸——被额度拒绝的调用不得在恢复时施加（#119） |
| `v0.14.0` | 2026-12-07 | 新增(externalharness)：Runner 接缝与容器执行后端（#79） |
| `v0.13.0` | 2026-12-06 | 新增(artifactstore/s3)：对象存储适配器 + minio 真服务验收（R-04 / #83） |
| `v0.12.0` | 2026-12-06 | 新增(artifactstore)：产物存储 SPI + 本地适配器（R-04 / #83） |
| `v0.11.0` | 2026-12-06 | 新增(externalharness)：消费 kernel v0.81.1——超时/取消改报 partial（Refs #79） |
| `v0.10.0` | 2026-11-29 | 新增(cluster)：三缝接线——DeltaSink 增量宿主通道 / worker 账本 / 任务身份面(#61 #62 #63) |
| `v0.9.0` | 2026-11-28 | 新增(trace)：统一 Trace 可观测——run_id 贯通 + Session/Run/Turn 读模型 + 运营八问（#42 W5） |
| `v0.8.0` | 2026-11-26 | 新增(cluster)：claimNext 单次 Claim + README 裁定段（#24 方案 C①） |
| `v0.7.1` | 2026-11-26 | 构建：依赖地板追到最新——kernel v0.78.0 / guardx v0.30.0 / pkg v0.61.5（入驻 oagentkit 矩阵后的地板时效对齐） |
| `v0.7.0` | 2026-11-26 | 新增(agentloop)：接上工具调用账本——执行前落 planned、恢复按账本续跑 |
| `v0.6.4` | 2026-11-24 | 文档(site)：生成页随 v0.6.4 段重生成——版本记录页 + llms.txt 追平 |
| `v0.6.3` | 2026-11-24 | 新增(agentloop)：工具事件拆成执行前请求+执行后收口（批669 面2 事件映射的上游前置） |
| `v0.6.2` | 2026-11-24 | 新增(agentloop)：tool_call 事件补结果字节数（审计轨迹面） |
| `v0.6.1` | 2026-11-23 | 重构(storage)：storage 纯化拆分——sqlite.go 移 storage/sqlitestore（modernc 驱动边不进纯化包；bianque 双 driver 注册 panic 实弹）+ *SQLite 补 CommitWithEvents 转发（批662 assemble 能力断言恒 false 缺口）+ 检测回归钉 |
| `v0.6.0` | 2026-11-23 | 新增(chat)：流式增量回调 OnDelta + agentloop content_delta 事件 |
| `v0.5.1` | 2026-11-23 | 新增(adjudicate)：逐项观测钩子 Observer + ErrNotUncertain 并发分类 |
| `v0.5.0` | 2026-11-23 | 新增(adjudicate)：副作用未知态周期裁决框架（#1） |
| `v0.4.2` | 2026-11-23 | 格式(site)：架构图按 goagent-kernel 站视觉口径重绘（分层卡片 + 单向箭头 + 图注） |
| `v0.4.1` | 2026-11-23 | 修复(site)：正文链接补 base 前缀（子路径部署下的 404）+ 内部链接门禁 |
| `v0.4.0` | 2026-11-23 | feat(cluster)：多副本高可用模板（PG + worker 池）+ 业务幂等键接缝 |
| `v0.3.0` | 2026-11-22 | feat：收编三个演示与容器后端参考实现（kernel v0.68.0 迁出） |
| `v0.2.0` | 2026-11-22 | feat：收编 pgstore 与 sqliteadapter 参考实现（自 goagent-kernel 迁入） |
| `v0.1.0` | 2026-11-21 | goagent-runtime v0.1.0：goagent-kernel 的 Agent 运行时装配层 |

> 完整变更：仓内 [CHANGELOG.md](https://github.com/yi-nology/goagent-runtime/blob/main/CHANGELOG.md)。
