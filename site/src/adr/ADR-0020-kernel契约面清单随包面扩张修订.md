---
title: ADR-0020 · kernel 契约面清单随包面扩张修订
description: 契约面是封闭集合但不是死名单——随 kernel 包面扩张修订、由脚本双向对账；红线始终是「不发明第二套判据」。
---


| 项 | 内容 |
|---|---|
| **状态** | 已采纳（Accepted） |
| **日期** | 2026-12-08 |
| **背景** | ADR-0002 把「本仓对 kernel 的 import 只允许契约面」写成纪律，并给了当时的包清单（checkpoint / controlplane / eventbus / sideeffect / sidetest / taskboard / tenant）。kernel 的包面扩张后（v0.85.0 起），`pgstore` 的**生产代码**已经 import `scheduling`（租约判定面 `scheduling.TaskLeaseOracle`）与 `runner`（选择判据本体 `runner.Select` / `runner.Match` / `runner.SelectFair`），测试面另涉 `artifact` / `backend` / `delegate` / `invocation/invocationtest` / `taskboard/boardtest`——清单没跟上 ⇒ **字面违规**。但这些 import 全部在**消费** kernel 的判据本体，本仓没有发明第二套判据 ⇒ **精神合规**。 |
| **决策** | 把「契约面」定义为**封闭集合**并随 kernel 包面扩张修订：生产代码只允许契约面（checkpoint / controlplane / eventbus / invocation / runner / scheduling / sideeffect / taskboard / tenant），测试代码额外允许 kernel 的判据套件面（artifact / backend / delegate / invocation/invocationtest / runner/runnertest / sidetest / taskboard/boardtest）。清单写进 AGENTS.md，并由 `scripts/check-kernel-import-faces.sh` 与实际 import 面**双向机械对账**（越界红；清单里有而实际没人用也红）。 |
| **后果** | ① 红线不变：**不发明第二套判据**——纪律管的是「判据从哪来」，不是「不许 import 判据包」；② 清单滞后当场红，不必等人想起来；③ 代价是 kernel 每轮包面扩张都要跟一次清单（这正是要付的代价：纪律文本与现实的对账是机械的，不是自觉的）；④ 「移边」方案不采纳（推导见下）。 |
| **依据** | ADR-0002（判据归 kernel，本仓只接线；「import 只允许契约面」的原始口径）；ADR-0019（`pgstore.MachineStore.Select` 复用 `runner.Select` / `runner.SelectFair`，`pgstore.BoardStore.TaskLeaseAlive` 实现 `scheduling.TaskLeaseOracle`——已采纳的接线形态）；issue #137 的倾向（「判据消费方向是对的，清单该追上现实」）。 |

&gt; **一句话结论**：契约面是封闭集合但不是死名单——随 kernel 包面扩张修订、由脚本双向对账；红线始终是「不发明第二套判据」。

---

## 字面违规 ≠ 精神违规

「纪律文本写了 8 个包，生产代码 import 了 10 个」——单看这句话是违规。
但要看**import 进来干什么**：

- `pgstore/board.go` import `scheduling`，是为实现 `scheduling.TaskLeaseOracle`
  （任务租约是否还活着的判定面）——**租约怎么判是 kernel 的判据**，本仓只是
  把它落到 PostgreSQL 的行上；
- `pgstore/machine.go` import `runner`，是用 `runner.Select` / `runner.Match` /
  `runner.ErrNoCandidate` 做执行机选择——**选谁跑是 kernel 的判据**（ADR-0019），
  本仓只把候选与权重喂进去。

也就是说：这些 import 是**消费判据本体**，不是**另写一套**。ADR-0002 的红线
（「不发明第二套判据」）没有被越过，被越过的是**清单的时效性**。

## 两个方案，为什么选修订清单

issue #137 给的二选一：

| 方案 | 做法 | 代价 |
|---|---|---|
| 1. 修订清单（采纳） | 契约面定义成封闭集合并纳入 scheduling / runner，测试面单独开一个集合 | 每次 kernel 包面扩张要跟一次清单（机械对账兜住） |
| 2. 移动装配边 | 把 runner / scheduling 的消费从 pgstore 挪到消费侧（cluster 已有装配层），pgstore 只留存储形态 | 要改已落地的接线形态（ADR-0019 已采纳），把 kernel 判据的接线成本转嫁给宿主；且 pgstore 作为**参考实现**的意义正在于「把判据原样落到真库上」 |

选 1 的理由有三条，且互相独立：

1. **issue 本身的倾向**：「判据消费方向是对的，清单该追上现实」；
2. **ADR-0002 的原则**：判据归 kernel、本仓只接线——「接线」本来就包含*调用*
   kernel 的判据接口；方案 2 反而把判据从参考实现里摘出去，与「参考实现 =
   判据原样落库」的定位相悖；
3. **方案 2 的成本不对称**：它要动已采纳的接线形态，而方案 1 只动纪律文本。
   **在两种方案都能让红线成立的面上，先选代价小的那一个。**

## 为什么测试面要单独开一个集合

生产面与测试面的判据义务不同：

- 生产代码消费的是**判据本体**（接口 + 选择/租约判定）⇒ 落在契约面；
- 测试代码消费的是**共享契约套件**（`sidetest` / `taskboard/boardtest` /
  `invocation/invocationtest`）与 kernel 的**执行体/委派契约**（`artifact` /
  `backend` / `delegate`）⇒ 落在判据套件面。

合成一张表会丢掉这个区分：套件包出现在生产面清单里，会让人以为生产代码
可以 import 套件——那才是真的松了口子。

## 清单与现实的对账必须机械

纪律文本靠人记得更新 = 没有纪律。所以清单与实际 import 面的对账落成脚本
（`scripts/check-kernel-import-faces.sh`），并**双向**判：

- 实际 import 落在清单外 ⇒ 红（越界）；
- 清单里有、实际没人用 ⇒ 红（清单过时）。

第二条常被忽略，但它是「清单会漂」的**唯一**刹车：只判第一条的话，清单只会
单调变大，最后变成一张没人敢删、也不准的表。

## 边界

- 本单只改纪律文本与判据接线面，**不改任何判据本体**；
- 适用范围只有 AGENTS.md 点名的两个参考实现（`pgstore/` / `sqliteadapter/`）；
  其余包是装配层，本来就可以按需接 kernel 的判据面，不在本纪律范围内；
- 清单的**真相源是 AGENTS.md**（纪律文本），脚本只对账、不另存一份清单。

