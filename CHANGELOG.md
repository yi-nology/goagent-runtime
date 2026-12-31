# goagent-runtime CHANGELOG

> 本文件由 `matrix-tools/scripts/gen_changelogs.py` 从 git 历史生成，按 tag 切段、取每段内的 conventional commit 渲染。

## [v0.21.5] — 2026-12-31

### 修复(pgstore)：归档载荷改走 JSON 编码转义 + 清理引入进度游标（#260 #261）

#261（归档载荷非法 JSON）
- encodeSnapshotRow / encodeTaskRow 从手工拼接字符串改为 encoding/json 结构体
  编码（字段顺序/形状不变，关闭 HTML 转义），标题/主键含引号、反斜杠、换行、
  控制字符时归档桶与墓碑载荷仍是合法 JSON。
#260（清理队头阻塞，保留策略静默失效）
- pgref_archive_cursor 新增 cleanup_pos / cleanup_key 两列（schemaDDL 建表 +
  EnsureSchema 幂等补列），记录本轮清理扫到哪一行；清理取批改为 keyset 窗口
  (进度游标, 导出上界]，扫到窗口末尾绕回队头重扫（本地写，不走 GREATEST）。
- 三个清理面（事件 / 快照 / 任务）本批没有可清行时进度游标照样前进；队头一批
  暂时清不了的行（活跃运行 / 终态时刻未知 / 未到保留期）不再永久挡住其后超期行。
- 公开 API 与 ArchiveStats 形状不变。
测试
- 新增不依赖 PG 的纯函数回归：archive_encode_test.go（TestArchiveEncodeRowsEscapeJSON）
  与 archive_cleanup_scan_test.go（TestNumericCleanupStart / TestKeyCleanupStart /
  TestCleanupScanRoundRobinCoversAllRows）。
- archive_test.go 新增真 PG 用例 TestArchiveCleanupBlockedHeadDoesNotStall
  （无 GAK_PGREF_DSN 显式 skip；CI integration 作业真跑）。
- docs/RETENTION.md §4.1/§7 同步清理进度游标判据与用例指针。

### 修复(ci)：重生成站点参考页与 llms.txt——消除生成物不同步（main CI 红）

site 的 gen_reference_pages --check 报 packages.md 与 llms.txt 与仓库事实不同步；
跑 npm run gen:reference 重生成（仅 2 文件 3 行差异）。

### 重构(containerbackend)：11 处 resp.Body JSON 解码收编 httpjson.DecodeJSON + s3 登记读体封顶（pkg v0.89 依赖红利，audit 2026-12-24）

- docker/dockersession/dockersessionexec/opensandbox{wire,egress} 共 11 处
  `json.NewDecoder(resp.Body).Decode` → `httpjson.DecodeJSON(resp, &x, 0)`
  （pkg v0.89.0 #832 的动机场景逐字命中：无上限、不排空、半截 JSON 当完整
  报文——收编后 64MB 上限 + ErrBodyTooLarge 显式报错 + 连接复用排空；
  错误包装前缀逐字保留，调用方文案判定不受影响）
- artifactstore/s3 readRecordByKey：登记信息（自写小 JSON）读体封顶 1 MiB，
  超限按损坏处理，不拿半截当完整报文
- docker logs / k8s transport 的整读**不动**：日志是有效载荷语义，封顶=
  静默截尾，须带显式截断标记另行设计
- GOWORK=off 根/s3 两模块 build/vet/test 全绿（26+1 包 ok）

- 构建：oekit 依赖地板增量追平（pkg v0.90.0，2026-12-25 三波）
- 构建：oekit 依赖地板增量追平（pkg v0.89.1，2026-12-24 二波）
- 构建：oekit 依赖地板追平（2026-12-24 波）

全部 3 个模块（根 / bridge / artifactstore/s3）的 oekit require 抬到权威 BOM v0.16.14 地板：
- pkg v0.87.0 -> v0.89.0（根）；bridge、artifactstore/s3: v0.85.0 -> v0.89.0
- concurrency v0.54.0 -> v0.55.0（根）；bridge、artifactstore/s3: v0.52.0 -> v0.55.0
- logx v0.18.0 -> v0.19.0（根 indirect）；bridge: v0.16.0 -> v0.19.0
- workflow v0.14.0 已在地板，保持
无 breaking 适配（GOWORK=off go build ./... / go test ./... 三模块全绿）。


- 杂务(site)：重生成站点参考页与 llms.txt（pgstore 生产代码行数随 #260/#261 变化）

site/scripts/gen_reference_pages.mjs --check 在 CI 站点构建作业判红
（site/src/reference/packages.md、site/src/.vuepress/public/llms.txt
与仓库事实不同步）；按 AGENTS.md 约定重跑生成器提交生成物。

- 杂务(deps)：三方与家族依赖保鲜——三模块 go get -u + tidy（2026-12-24）

- 根/bridge/artifactstore.s3 三模块：oekit/pkg 地板 v0.89.0→v0.89.1（pkg#840）
- bridge 桥面随升：agent v0.18.3→v0.20.0、guardx v0.34.1、llm v0.28.0
- artifactstore/s3 自版本对齐 v0.21.4；modernc.org/libc、golang.org/x/exp 等间接推进
- 站点投影页 packages.md 以 go.mod 为事实源重生成
- 本地 GOWORK=off 三模块 go build/vet/test 全绿（26+3+1 包 ok，零 FAIL）


- 文档(site)：站点生成页同步 v0.21.5 发布说明（releases.md + llms.txt）

node site/scripts/gen_reference_pages.mjs 重生成：releases.md 新增 v0.21.5 行，
llms.txt 已发布版本计数 37 → 38、最新 v0.21.5（PR #263 CI 站点构建门禁）。

- 文档(site)：packages.md 随 oekit 地板（pkg v0.89.0 等）重生成
- 文档(site)：站点生成页同步 v0.21.4 发布说明

## [v0.21.4] — 2026-12-22

### 修复：oekit v0.87/workflow v0.14 兼容——sse ctx-only/envx 严格报错/UnboundedConcurrency

- 5d12bc7

- 构建：oekit 依赖追平——pkg v0.87.0/concurrency v0.54.0/logx v0.18.0/workflow v0.14.0

- 文档(site)：站点生成页按依赖升级后的事实重同步

## [v0.21.3] — 2026-12-20

### 新增(deploy)：Kubernetes 部署形态参考——控制面多副本 + 远程执行机 + PDB + HPA（runtime#180）

- deploy/k8s/：cluster 多副本 Deployment（terminationGracePeriodSeconds >
  租约 TTL，对接 CloseGraceful 排空）+ worker 拉取式执行机（能力标签声明）
  + PDB（接管窗口安全下限）+ HPA 模板（队列深度/InFlight/认领等待三信号，
  非 CPU；缩容窗口放宽给排空留时）
- README：SIGTERM→CloseGraceful 最小接线骨架 + 伸缩信号表 + 能力标签→
  节点池映射样例 + 诚实验证边界（离线结构校验；schema/滚动/排空实测待
  集群可达轮次）
- 参考实现定位：宿主抄它不 import 它（ADR-0006 同款）；判据本体在
  cluster/taskboard（#86 已落）
Refs #180

### 新增(externalharness)：真二进制验收矩阵 + 门禁（runtime#174）

把「纸面兼容矩阵」推进为**可机械校验的六维度验收矩阵**：执行 / 流式 /
续跑 / 取消 / 沙箱 / 对账 × 通用 CLI / Codex / Claude Code / OpenCode。
矩阵（docs/EXTERNAL-HARNESS.md §4）每格只有两种形态：
- 用例指针（必须同时标证据等级：真二进制 / 真进程 / 协议面 / 接缝面）；
- 显式 Unsupported（必须写原因）。
**证据等级就是裁决**——没有真二进制证据的格子不许升 ✅，协议面 / 接缝面
与真二进制在表里一眼可分，纸面支持无处藏。
新增交付物：
- externalharness/claude_real_test.go：Claude Code 真二进制健康探测。
  未安装即 t.Skip 并打印起法（不伪造「已验证」）；只跑版本 / 健康探测，
  **不发模型请求**；协议未验证 ⇒ Build/Parse 一律报错，绝不伪造解析成功。
- scripts/check-harness-matrix.sh：矩阵门禁。逐格判「指针 + 证据等级」或
  「Unsupported + 原因」→ 核指针指向的测试函数真实存在 → 核真机起法写进
  文档；判据跑不起来（文档缺失 / 表解析不出）同样判红。带 --selftest：
  造好样例与 5 个坏样例（空格子 / 假指针 / Unsupported 缺原因 / 缺证据
  等级 / 缺维度行）自证判红，临时文件落在 mktemp 目录、跑完即删、仓内零残留。
- .github/workflows/ci.yml：接到既有 test 作业尾部（**加 step 不加 job**，
  避免 required checks 自锁）。
矩阵里的真实结论（不拿合成事件冒充真机）：
- 通用 CLI 执行格是唯一「真二进制」格（sh + python3 真子进程）；
- Codex / Claude Code 的真二进制验收目前只有版本与健康探测过了真机；真实
  模型调用（执行 / 流式 / 续跑 / 取消）需宿主凭证与外网 ⇒ 本仓 CI 不做，
  相应格如实标 Unsupported；
- OpenCode 本机无真二进制、无协议适配器 ⇒ 整行 Unsupported；
- 取消 / 对账 / 沙箱 的语义属 Executor 与容器 Runner 面（与执行体无关），
  按此标注证据等级，不把接缝面说成真机。
#175 的 Workspace / Artifact / 控制面闸联合故障矩阵已由 PR #191 合并进
main（commit fb70888，issue 已关闭）：四格（每格真 PG + 内存对照）——
Gate 恢复 × workspace Reattach 竞争耗尽 / 控制面 RerunFrom × 产物记录读
失败 fail-closed / Rerun × 控制指令陈旧 rejected_stale / 三者同拍叠加，
每格断言终态 + 事件面 + 快照可续跑，并负向断言无 goroutine 泄漏、无静默
成功。本分支基于 main，天然含该成果，不重复实现。

### 修复：workflow v0.12.0 迁移补全——Case 双返回接住（errcheck 门禁）+ 站点生成页重同步

- 76c2a81

### 修复(cluster)：等待起点按投递顺序排队——同会话并发投递不再拿到别人的结果

等待起点（本次投递前的事件面水位线）是**每次投递**的属性，而 sessionID 是长期会话身份——同一会话的第 2 轮与第 1 轮共用一个 ID。issue #126。
病灶：baselines 是**每会话单槽** ⇒ 后一次投递覆盖前一次的起点 ⇒ 先到的等待方从后一轮的起点开始扫，先撞上后一轮的结果——拿到的是别人的结果（fail-open 但答非所问）。WaitSince 只按 sessionID + 事件类型匹配，没有轮次归属。
改动：
- cluster/cluster.go baselines 由单槽 map[string]uint64 改为**队列** map[string][]uint64：同会话内第 N 次投递 ↔ 第 N 次等待，一一配对；等待**成功**才消费起点（超时/取消不消费——重试仍从同一起点等，起点是「本轮」的锚）；
- cluster/cluster.go Submit/Wait/Run 与包注释补边界声明：**同一会话的并发投递不受支持，宿主须按会话串行化投递与等待**（执行侧本就按「一会话一副本」判据，taskboard：进行中 ⇒ ErrTaken）；本单只关等待归属面，不动执行侧语义；
- cluster/cluster.go Submit 加「未消费等待起点」上限（64）：堆到上限就**响亮拒绝**新的投递（且在投递之前拒，不留「没有等待起点的作业」）——静默丢起点会让那一轮的结果被下一次 Wait 误取。
未做（issue 建议切片 2，属超单仓范围，待人工定夺）：
- 未做「投递时铸造 correlation ID 进 Result 事件载荷、Wait 按 ID 过滤」的结构口径：结果事件载荷是**跨仓事件面契约**（pgstore 事件消费方要对账），taskboard.Task 又没有 payload 字段（契约面归 kernel），改它要跨仓对账 + 内核契约评估——本单只做等待归属面的仓内收口，不自行扩大范围；该切片的取舍已在本单的 issue 回执里标记待人工定夺。
验证：
- 新增两条回归用例（cluster/pg_cluster_wait_test.go，真 PostgreSQL）：TestClusterWaitRoundAttribution（同会话两轮投递 ⇒ 第一个 Wait 拿第一轮、第二个 Wait 拿第二轮）、TestClusterSubmitRejectsTooManyPendingWaits（未消费的等待起点堆到上限 ⇒ 响亮拒绝新的投递）；
- 反向验证：把起点登记改回单槽覆盖 ⇒ TestClusterWaitRoundAttribution 转红（第一次等待拿到第二轮的结果：got="第二轮" want="第一轮"），与 issue 描述的「拿到上一轮的结果」同形；还原后转绿；
- GOWORK=off go vet ./... / go build ./... / go test -race ./... -count=1 全绿（含真 PG 容器）；六个样例全部跑通；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
Refs #126

### 修复(containerbackend)：输出收集面三缺陷——k8s 帧长闸 / 超时输出回收 / 会话面无界声明

containerbackend 的输出收集面有三处不一致与一处无界声明缺口。issue #131。
1) k8sReadFrame 按线上长度无上限分配（P0）：
   帧头长度直取线上值后 make([]byte, length) ⇒ 帧错位 / 服务端异常时一个垃圾长度即触发巨分配（OOM/崩溃）；uint64 超 2^63 时 int64 转换翻负，make 直接 panic（makeslice: len out of range）。同文件错误消息路径用 LimitReader(1<<12) 克制作风，读取面同样该有闸。
   改动：新增 k8sMaxFrameSize（8 MiB）帧长闸 + ErrFrameTooLarge 哨兵；越界按协议错误断链——不分配、不截断（截断会把「坏帧」伪装成「短输出」）；k8sPumpExec 把协议违规**带出原因**（不混成「连接断 = 未收到终态」）。
2) Docker 一步式墙钟超时丢弃已产出输出：
   超时分支直接返回 Result{OK:false, Stderr: 墙钟说明}，**不读 logs** ⇒ 超时前容器已产出的 stdout/stderr 全丢，排障现场没了。容器此刻已被 SIGKILL 但还在（本函数返回才 remove）⇒ 日志读得到。
   改动：超时分支先读 logs 再返回（读日志用脱离取消的 ctx——此刻 ctx 已被墙钟取消，不脱离则请求立刻失败）；容器 stderr 与 stdout 一并带回，墙钟标记留在 Detail["budget_exceeded"]=wall_clock；回收失败不静默，写进 stderr。
3) 会话面无界缓冲无声明：
   一步式有 Capable() 如实自报「兜不住输出截断」（要求 MaxBytes 时返回 false），会话面没有等价声明——SessionCall 无 MaxBytes，三份实现都把输出原样累积、原样带回 ⇒ 一条无界输出的命令能把宿主进程内存打爆。
   改动：containerbackend/session.go 的包注释与 SessionCall 文档补「输出无上限，宿主须自行约束」的边界声明；**不加 MaxBytes 字段**（加了涉及三后端兑现，属另行裁定，issue 边界已声明）。
验证：
- 新增回归用例（containerbackend/output_collect_test.go）：TestK8sReadFrameLengthGate（正常帧照读 / 127 形态长度翻负 / 127 形态超上限 / 126 形态不误伤）、TestK8sPumpExecProtocolErrorPropagates（协议违规带出原因）、TestDockerExecWallClockKeepsProducedOutput、TestDockerExecWallClockRecoversStderr；
- 反向验证：去掉帧长闸 ⇒ 用例 panic（makeslice: len out of range，与 issue 描述的「垃圾长度即巨分配/崩溃」同形）；只回退 docker.go ⇒ 两条超时用例转红（stdout=""，已产出输出丢失）；还原后全绿；
- GOWORK=off go vet ./... / go build ./... / go test -race ./... -count=1 全绿（含真 PG 容器）；六个样例全部跑通；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未给 SessionCall 加 MaxBytes 字段（涉及三后端兑现，属另行裁定——issue 边界）；
- 未给日志读取（docker.go 的 io.ReadAll）加输出上限：一步式的无界输出由 Capable() 的诚实自报兜着（要求 MaxBytes 时返回 false），本单只补会话面的声明面；
- 未做真机/真凭据实测：判据面是假引擎 + 合成帧；真 Docker / 真 K8s 集群的行为需真机环境复跑。
Refs #131

### 修复(bridge/llmchat)：流式工具片段的 index 按调用身份分配——指针 map 是死逻辑

流式工具片段的归并键只有 index（chat.DeltaAggregator 严格按 f.Index 归组，Index<0 的片段被丢弃），而旧实现拿**指针**当 map 键。issue #129。
病灶：
- sr.Recv() 每次返回新对象 ⇒ &msg.ToolCalls[i] 逐条新分配 ⇒ map[*schema.ToolCall]int 恒不命中，「命中就复用」的分支是**死逻辑**；
- 恒不命中之后，Index==nil 的兜底给每片发一个递增新 index ⇒ 同一个逻辑调用被拆成 N 个残缺调用（参数拼不全、ID 丢失）。主流适配（OpenAI/Claude 流式）都填 Index，当前不触发；eino 适配器面不保证所有供应商都填，一旦命中即静默碎片化。
改动：
- bridge/llmchat/llmchat.go chatStream：删掉指针 map，index 分配改成三档口径——
  1. 适配器填了 Index ⇒ 直接用（它就是适配器给的归组键），同时把 ID→index 记进身份表（有的适配器只在首片填 Index、后续片只带 ID，靠这张表归回同一次调用）；
  2. 没填 Index 但有 ID ⇒ 按**调用身份**归组：同 ID 的片段归同一 index，参数能拼全；
  3. 既没 Index 也没 ID ⇒ 片段归属不可判定 ⇒ fail-fast 显式报错（「适配器未填 Index/ID，流式工具归并不可靠」），绝不静默碎片化；
- 兜底 index 不与已见的显式 index 撞号（显式 index 会把兜底计数器顶上去）。
验证：
- 新增四条回归用例（bridge/llmchat/llmchat_stream_index_test.go）：TestStreamToolCallNoIndexGroupsByID（同 ID 无 Index ⇒ 归成一次调用、参数拼全）、TestStreamToolCallNoIndexDistinctIDs（不同 ID ⇒ 归成两次、参数不互串）、TestStreamToolCallIndexOnlyOnFirstFragment（只在首片填 Index ⇒ 后续片归回同一次调用）、TestStreamToolCallNoIndexNoIDIsError（无 Index 无 ID ⇒ 显式报错）；
- 反向验证：还原旧实现 ⇒ 四条全红（同 ID 片段被拆成 2 次、不同 ID 被拆成 3 次、只在首片填 Index 的被拆成 2 次、无 Index 无 ID 不报错）；还原后全绿；
- bridge 嵌套模块内 go build / go vet / go test 全绿（llmchat、einotool、einochat/convert）；主 module 未受影响（本单只改 bridge 内的文件）；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未改归并判据本身（chat.DeltaAggregator 按 Index 归组的规则不动——issue 边界：本单只修片段的 index 分配面）；
- 未给 bridge 模块引入 oekit/pkg/errors 直接依赖：本文件沿用既有 stdlib errors（bridge/go.mod 里 oekit/pkg 仍是 indirect），错误处理统一由 #125 处置，本单不擅自抬依赖地板；
- 未做真机/真凭据实测：判据面是合成流替身（eino schema.Pipe），未接真供应商。
Refs #129

### 修复(cluster)：3 处裸 goroutine 改走 async.GoSafe（#123）

裸 go func 违反本仓门禁「goroutine 走 oekit/concurrency/async.GoSafe，
不裸 go func」——同仓 containerbackend 多处注释已自书这条门禁，同文件
cluster/machine.go 的执行槽循环也已用 async.GoSafe，这 3 处是漏网：
- cluster/machine.go RemoteExecutor.Start 心跳循环：最重的一处——心跳里有
  真实 DB 调用（租约续期 + 负载自报），裸 goroutine 下一次 panic 直接杀
  进程，与心跳的设计语义「心跳失败不中断执行，TTL 到点判离线」直接矛盾；
- cluster/machine.go RemoteExecutor.CloseGraceful 排空等待；
- cluster/cluster.go Cluster.CloseGraceful 排空等待。
改法：三处统一 async.GoSafe 包裹（排空等待那段只做 wg.Wait+close，包裹
零成本）。GoSafe 把 panic 收编上报（观测面留痕），心跳随之退出 ⇒ 不再
续期 ⇒ TTL 到点判离线：仍是「身份事实回归 DB 时钟裁决」，不伪造在线。
配套：cluster/goroutine_gate_test.go —— 仓级门禁自证（go/ast 判据，扫整
仓生产代码，任何 go 语句即红；测试代码不判）。反向验证已做：把心跳改回
裸 go func ⇒ 用例转红；改回 async.GoSafe ⇒ 用例转绿。
语义变更：无（纪律对齐切片）。

- 构建：oekit 依赖地板追平——workflow@v0.12.0（跨 org 地板波 reverse_floors）

workflow v0.12.0 BREAKING 迁移：NewSwitch 构造期拒 nil 改 (flow, error) 双返回——
exec.go 单调用点补错误处理（switchFunc 为非 nil 字面量，error 分支不可达但契约必须处理）。

- 构建：oekit 依赖地板追平——github.com/oekit/concurrency@v0.52.0（跨 org 地板波 reverse_floors）
- 构建：oekit 依赖地板追平——github.com/oekit/logx@v0.16.0（跨 org 地板波）
- 构建：goagent-runtime 子模块第一方地板追平——artifactstore/s3 与 bridge（跨 org 地板波）

artifactstore/s3：oekit/pkg v0.85.0、goagent-kernel v0.101.0、goagent-runtime v0.21.2；
bridge：oekit/pkg v0.85.0、goagent-runtime v0.21.2，间接 goagent-kernel v0.101.0。
两个子模块本地 GOWORK=off go build/test 全绿。

- 构建：依赖地板追平——oekit/pkg@v0.85.0、goagent-kernel@v0.101.0，同步站点参考页

github.com/oekit/pkg v0.84.0 → v0.85.0；github.com/yi-nology/goagent-kernel v0.100.1 → v0.101.0；
site/data/pitfalls.json kernelFloor 同步抬到 v0.101.0 并重生成 packages.md / pitfalls.md / llms.txt。
本地 GOWORK=off go build/vet/test 与 gen_reference_pages --check 全绿。

- 构建：oekit 依赖地板追平——github.com/oekit/pkg@v0.84.0（跨 org 地板波 reverse_floors）
- 构建：kernel 地板追平 v0.90.0（含 CHANGELOG v0.15.0 缺行补齐与站点页同步）

- 杂务(site)：重新生成 reference/packages.md 同步仓库事实
- 杂务(deps)：三方依赖全量升级到最新（2026-12-20）

- .
- artifactstore/s3
- bridge
由三方依赖升至最新兼容版 + go mod tidy 生成；本地 go build/vet/test 全绿。

- 杂务(site)：gen:reference 重生成（ci.yml 加门禁 step + 修 #192 遗留的生成页漂移）

两处变化，都是生成器的机械投影，不手改：
- site/src/reference/gates.md：test 作业多了一个 step（外部 Harness 验收
  矩阵门禁），作业清单随之变化。
- site/src/reference/packages.md 与 site/src/.vuepress/public/llms.txt：
  runtime 包生产行数 948 → 949。**这处漂移是 origin/main 上已有的**
  （PR #192 合并后没重跑生成器），不修的话 site 作业在 main 上本来就是红的。
生成器口径：node site/scripts/gen_reference_pages.mjs --check → 25 个产物
与仓库事实同步。

- 杂务(deps)：依赖地板追到最新——github.com/oekit/pkg v0.71.0

| 依赖 | 现地板 | 抬到 |
|---|---|---|
| `github.com/oekit/pkg` | `v0.70.1` | `v0.71.0` |
## 为什么
矩阵的**发版时刻地板时效**门禁（`verify_tag_floor --ref HEAD`）要求：各仓 HEAD
（= 下次发版会发出去的内容）的依赖地板，相对那一刻的依赖最新版本，不能已落后。
oekit 基座与矩阵模块都在高频发版 ⇒ 地板是**跑步机**，落后一格就会判红。
## 兼容性实测
本工具在提交前跑完 `go build` / `go vet` / `go test -race -count=1 ./...`（全绿才提交）
与 `go mod tidy -diff`（无漂移）⇒ 改动**只影响依赖版本**，零行为差异。
只改 `go.mod` / `go.sum` ⇒ 不需要 CHANGELOG 条目（版本段由下次发版的 `prewrite` 生成）。


- 文档(site)：releases.md/llms.txt 按 v0.21.3 待发版事实重同步
- 文档：站点生成页按迁移后代码事实重同步（+9 行 Case 迁移面）
- 文档(site)：同步 reference 生成页——logx v0.16.0 地板涟漪
- 文档(site)：同步 reference/packages.md——pkg v0.84.0 引入 distlock/locallock 子包后枚举事实更新
- 文档(gates)：doc-path 豁免登记 docs/api-surface-v1.0.md（#183 §4 晋级评审产出物，落盘前指路合法）
- 文档(api)：Stable 晋级路线与 1.0-RC 冻结清单（runtime#183）

- docs/API-STABILIZATION.md：
  - 晋级判据四条（P1 语义收敛窗口 / P2 契约套件 / P3 真实消费面≥2 /
    P4 定级理由改写为承诺面）——机械形态逐条给出，缺一即暂缓
  - 40 包逐包评估：首批候选（artifactstore SPI/storage/pgstore/sqliteadapter，
    P2/P3 已备）+ 暂缓包全部给不晋级理由（workflow/agentloop/cluster/
    runtime 语义收敛窗口未起算等）
  - RC 冻结清单三档：包面（examples/internal 不进）/ 符号面（go doc
    快照入档，Stable 删改导出即红）/ 数据面（快照格式/PG schema/事件
    载荷键——与包面判据分立，各自兼容测试钉住）
  - 发布判据：1.0-RC checklist + GA 一个 minor 等待窗口
  - Deprecated 政策：替代符号必填（给不出 = 死代码直接删）、一个 minor
    删除窗口、替代符号存在性判据登记 matrix-tools verifier 侧跟进
    （执行面归判据主人，本仓不复制）
- api-lifecycle.yaml 注释登记晋级路线指针（schema 不动，verifier 兼容）
- 本文件的机器对账点写明：包集对账归 verifier；政策文不受机器管（改前手算）

- 文档(changelog)：预写 v0.14.2 待发版段（等待归属/流式归并/失败口径/输出收集面）

v0.14.1 之后的 4 个巡检修复提交，按家族工具 gen_changelogs.py 生成 v0.14.2 段：
- #126 cluster: 等待起点按投递顺序排队——同会话并发投递不再拿到别人的结果；
- #129 bridge/llmchat: 流式工具片段的 index 按调用身份分配——指针 map 是死逻辑；
- #130 agentloop: 模型失败路径 res.Status 落 failed——与输出契约失败路径同一口径；
- #131 containerbackend: 输出收集面三缺陷——k8s 帧长闸 / 超时输出回收 / 会话面无界声明。
CHANGELOG.md 按仓内既有做法只做**插入**（生成器产出的新段落在最前，既有段落与
手写补充一字未动）；site 的 releases 页与 llms.txt 按生成器同步。
CHANGELOG 覆盖检查（gen_changelogs.py --check）与 site 生成页检查、链接门禁、
站点构建均本地跑通。

- 文档(changelog)：预写 v0.14.1 待发版段（预算收场/恢复闸/goroutine 门禁/在途计数）

v0.14.0 之后的 4 个修复提交，按家族工具 gen_changelogs.py 生成 v0.14.1 段：
- #123 cluster: 3 处裸 goroutine 改走 async.GoSafe（心跳 panic 不再杀进程）；
- #124 cluster/machine: 在途计数增减对称（一次 panic 不再让执行机永久假满载）；
- #118 agentloop: 预算收场必须留下可恢复的历史（未答复调用补合成回填）；
- #119 agentloop: 恢复路径接上预算闸（被额度拒绝的调用不得在恢复时施加）。
CHANGELOG.md 按仓内既有做法只做**插入**（生成器产出的新段落在最前，既有
段落与手写补充一字未动）；site 的 releases 页与 llms.txt 按生成器同步。
CHANGELOG 覆盖检查（gen_changelogs.py --check）与 site 生成页检查、链接
门禁、站点构建均本地跑通。

- 文档(site)：同步生成页事实（cluster 生产代码行数变化）

site 的「机器事实 / 门禁体系 / 坑速查」三页是生成物（site/scripts/
gen_reference_pages.mjs），行数快照随仓库事实变。本次 cluster 包生产代码
行数 1964 → 1970（心跳与两处排空等待改走 async.GoSafe），全仓生产代码
30046 → 30052 行。
按仓内既有流程跑 npm run gen:reference 重新生成，未手改生成物内容。


- merge main into fix/runtime-126（合入后重跑站点生成器：生产代码行数随合并变化）
- merge main into fix/runtime-131（合入后重跑站点生成器：生产代码行数随合并变化）
- merge main into fix/runtime-129（合入后重跑站点生成器：生产代码行数随合并变化）

## [v0.21.2] — 2026-12-14

### 修复(ci)：kernel 契约面门禁的清单解析口径——注解里的包名不再算清单成员

主干 CI 自 2026-12-13 起判红（run 49070144710 / 49057256834），根因是 PR #241
（44 文件改指 guardx/backend 上游）更新了 AGENTS.md 的判据套件面清单，但注解
里仍留着反引号包名 `backend`：
    - 判据套件面（测试代码额外允许）：`artifact` ... `taskboard/boardtest`
      （`backend` 已于 kernel#658 改指 guardx 上游，不再消费 kernel 侧）
门禁 parse_faces 原口径是「把整行的反引号全收进来」⇒ 注解里的 `backend` 被
当成清单成员 ⇒ 判据 ④「清单里有、实际没人用的 kernel 包」判红（实际 import 面
里已无 backend，判红本身没错，错的是清单解析把注解当成了清单）。
改法：清单 = marker 之后**紧邻**的那串连续反引号包名；其后的说明性注解不再
计入清单。生产面/测试面的取法与四个判据（越界 / 过时四条）一字未改。
自证（本次新增，判据本体被改过 ⇒ 必须证明它仍有牙齿）：
- 脚本内置 --selftest，三条用例驱动**真实脚本**（子进程 + 注入清单文件与依赖面，
  不是另写一份判定逻辑）：① 注解里的包名不算成员 ⇒ 绿；② 清单过时 ⇒ 红；
  ③ 越界 ⇒ 红。断言双判据（不许有错误痕迹 + 必须出现成功标记），
  因为 macOS bash 3.2 上只看退出码会假绿。
- 顺序固定：**先自证、再收口**——自证放在主判定之前，否则真红时自证根本执行不到。
- 变异自证：把解析口径改回「整行抓反引号」⇒ 自证用例 ① 转红 ⇒ 证明判据有牙齿。
CI 侧无需改动（自证在脚本内自动跑，不新增 job ⇒ 不触发 required checks 自锁）。
Refs: yi-nology/goagent-runtime 主干 CI 红仓修复

### 重构(backend)：44 文件改指 guardx/backend 上游——kernel 门面只服务过渡期（kernel#658）

- import 全量切换:github.com/yi-nology/goagent-kernel/backend →
  github.com/oagentkit/guardx/backend(含 kernelbackend 别名形态,符号引用零改动)
- 地板:kernel v0.99.3 → v0.100.1(runner.Requirements.MinIsolation 随 kernel
  PR #744 改指上游,类型跨边界须同版对齐)、guardx v0.33.1 → v0.34.0(backend
  子包宿主)、x/sys v0.50.0 → v0.51.0(传递)
- 类型经门面别名编译期同一 ⇒ 切换是纯 import 路径变更,零语义差异
- kernel 侧 backend 门面自此零外部消费方,按 A1 模板可在下一 minor 拆除
- make check 全绿(vet/errcheck/test/deps)

- 杂务(deps)：追平 oekit 依赖地板到 @latest

- 对 go.mod 中全部 github.com/oekit/... require 执行 GOPROXY=direct go get @latest
- GOPROXY=direct go mod tidy + go build ./... + go test ./... 全绿（含嵌套 go.mod）
- 分支 build/oekit-floors-20261213


- 文档(release)：v0.21.2 发版准备——kernel 契约面门禁清单解析口径修复（#242）+ backend 改指 guardx 上游（#241）+ 六仓依赖地板抬到 @latest（#240）

- CHANGELOG.md：新增 v0.21.2 段（由家族工具 matrix-tools/scripts/gen_changelogs.py
  --next-version v0.21.2 生成，本地以覆盖级判据自检 ✓）；
- site/src/reference/releases.md：新增 v0.21.2 行；
- site/src/.vuepress/public/llms.txt：已发布版本计数 34 → 35，最新 v0.21.2。
本版内容（v0.21.1..main 三个提交）：
- #242 修复(ci)：kernel 契约面门禁的清单解析口径——注解里的包名不再算清单成员
  （主干 CI 红仓修复：清单解析把 AGENTS.md 的说明性注解当成清单成员 ⇒
  判据 ④「清单过时」判红；改法 + 内置 --selftest 自证，变异自证确认判据有牙齿）；
- #241 重构(backend)：44 文件改指 guardx/backend 上游（kernel#658），
  kernel 侧 backend 门面自此零外部消费方；
- #240 杂务(deps)：追平 oekit 依赖地板到 @latest。
Refs yi-nology/goagent-runtime#240 yi-nology/goagent-runtime#241 yi-nology/goagent-runtime#242


## [v0.21.1] — 2026-12-13

### 修复(cluster)：Pending 读挂起态改走 Resume——竞争窗口下不再把空串用户消息写进会话（#235）

Cluster.Pending 自称「只读，不落决策」，实现却走 loop.Run(ctx, sessionID, "")
——Run 的 user 是**非 nil 指针**（空串），与 Resume（user=nil）只差这一指针。
竞争窗口（Load 确认 waiting 之后、loop 内部 loadHistory 之前，另一方把会话
推进出挂起态）里，挂起短路不再触发 ⇒ 空串用户消息被 append 进历史并真调一轮
模型 ⇒「只读」入口改写了会话、烧了一轮模型调用；终态会话还会被一条空消息
重开（Run 不受 loop.go 的终态检查保护——那条只拦 Resume）。
改法：一行换用 loop.Resume(ctx, sessionID)——
- Resume 传 user=nil ⇒ **绝不追加用户消息**；
- 终态快照被 loop 的终态检查拦下（不调模型）；
- 挂起态下两者短路行为完全一致（PendingCallID 与状态照旧）。
新增用例（cluster/pg_cluster_pending_test.go，真 PG）：并发反复读挂起态的
「风暴」+ 同时把会话推进出挂起态（Approve）⇒ 断言模型在任何一次调用里都
没见过**空内容的用户消息**。
变异自证：回退本改动 ⇒ 该用例转红（模型看到了空用户输入）。

### 修复(agentloop)：异步审批路径补齐工具事件配对——批准补 EventToolCall、拒绝改 EventToolResult（#234）

loop.go 冻结的工具事件配对契约：EventToolCall = 执行**前**的请求事件（参数
完整、副作用未施加）/ EventToolResult = 执行**后**的收口事件（outcome + 结果
内容），两侧用 call_id 配对。**异步审批路径**此前违反这条契约：
- 批准路径：Tools.Execute 之前没有任何 EventToolCall ⇒ 宿主 SSE 工具卡
  「有收口无创建」，卡上没有参数；
- 拒绝路径：发的是 EventToolCall（执行前事件）却塞着收口事件的 outcome 键
  ⇒「有创建无收口」且键错位，卡片永不闭合。
改法（与 drive 内联路径同源）：
- 批准分支在 Tools.Execute **之前**发 EventToolCall{call_id, tool, args}
  （args 从挂起时的 call 恢复——获批的是带参数的具体动作）；
- 拒绝分支改发 EventToolResult{call_id, tool, outcome: "approval_denied",
  content}。
新增用例（agentloop/loop_approval_events_test.go）：批准路径断言「恰好 1 条
tool_call（call_id+tool+args）+ 1 条 tool_result（call_id+tool+outcome）」且
发射序为创建→收口；拒绝路径断言「0 条 tool_call + 1 条 outcome=approval_denied
的 tool_result（带拒绝观察内容）」。
变异自证：回退本改动 ⇒ 两条用例精确转红（批准路径 0 条 tool_call；拒绝路径
1 条 tool_call）。

### 修复(cluster)：分派判据改为「本轮输入是否已 commit 进历史」——崩溃接管/失败重试不再重复追加用户输入（#233）

Run 与 Resume 的唯一差别是**要不要追加用户输入**。集群形态的 Run/Resume
分派此前只认「暂停收敛快照」（IsPausedSnapshot）⇒ 任何**中途已提交**的快照
都走 Run ⇒ Task.Title 被再追加一遍：
- 崩溃接管：副本 A 跑到首 commit 之后被打断（进程死 / 租约失格）⇒ 副本 B
  接管同一任务再跑 ⇒ 同一句用户输入被追加两遍，模型看到用户把同一句话说了
  两遍 ⇒ 对话语义被污染；
- 失败重试：模型瞬时故障 → commit(StatusFailed) → 任务归还 → 重领 → 再 Run
  ⇒ 每次失败重试再叠一条。
改法：
- 新增 agentloop.InputCommitted(snap, input)：快照历史里已有一条内容等于
  input 的**用户消息** ⇒ 本轮输入已 commit。读不到 / 解析不了 / 没有该输入
  ⇒ false（纯只读判据，不改快照）；
- 分派判据改为「暂停收敛快照 **或** 输入已 commit ⇒ Resume；快照不存在 ⇒
  Run 带 Title」。paused 形态只是本判据的特例，不该是唯一入口。
新增用例：
- agentloop/loop_input_committed_test.go：InputCommitted 判据（命中 / 换输入
  / 无快照 / 空输入）；
- cluster/pg_cluster_duplicate_input_test.go（真 PG）：① 崩溃接管场景——副本 A
  在首 commit 之后被打断、副本 B 接管 ⇒ 断言模型看到的同名用户输入 ≤ 1；
  ② 失败重试场景 ⇒ 同样断言。判据直接看**模型收到的消息面**，不靠内部计数。
变异自证：把分派判据改回 IsPausedSnapshot ⇒ 两条 PG 用例转红（模型看到 2 条
同名用户输入）；改回 ⇒ 全绿。
已知语义变化（同时写进 PR 正文与 issue 回执）：失败重试现在走 Resume ⇒ 轮次
快照是 failed（终态）时，agentloop 的终态检查会直接返回 failed，不再静默重跑
整轮。这与 kernel「终局不可续跑，重开是 Reopen 的事」的纪律一致；「中途被打断」
（快照非终态）的接管路径不受影响，照常续跑。

- 构建(deps)：六仓地板全量抬到最新——kernel v0.99.3/pkg v0.80.1/concurrency v0.49.0/workflow v0.11.7/agent v0.18.3/guardx v0.33.1/obs v0.12.0/promptx v0.12.1/tools v0.20.1

- 主模块九条同批抬；bridge 抬 llm v0.27.4 + pkg v0.80.1（textx v0.16.0、
  concurrency v0.49.0 随地板）；artifactstore/s3 抬 kernel v0.99.3 + pkg
  v0.80.1 + aws-sdk-go-v2 五件小步进；三模块 go mod tidy -diff 零漂移
- kernel v0.99.0（#686，BREAKING）：sideeffect.Classify 超时改判
  ClassUncertain——下游接线已在位（pipeline ClassUncertain→KindUncertain、
  journal 记 invocation.StateUncertain、三套存储 ResolveUncertain 对账闭环），
  本轮以 sidetest 新场景 timeout_classify_uncertain_resolve 实测通过；
  TimeoutDetector 不注入：本仓生产代码无自有超时包装形态，缺省
  DeadlineExceeded 判定足够
- kernel v0.99.1/v0.99.2：SeqGate 机制上提 pkg/seqgate + Commit 出口与已落库
  地板回归——runtime 全部经 Committer 落库自动接上，无直接 gate 写点；哨兵
  继续只判 checkpoint.ErrStaleSeq（上提后 errors.Is 口径不变的判据复核过）
- kernel v0.99.3（#725）：scheduling 配额余额判定防 int64 回绕——本仓不自建
  QuotaStore，行为面变化=巨额单笔从静默放行变拒绝，与既有 ErrQuotaExhausted
  分支自然合流
- concurrency v0.49.0（#470，可观测语义 BREAKING）：async.PanicError.Error()
  补类型段——本仓 panic 路径全在 GoSafeLabeled/loop.Run 的 fire-and-forget
  形态（guarded 上报原始 panic 值，handler 日志逐字不变），Error() 文本变更
  零命中；ErrorLegacy 兼容出口不需要
- agent v0.18.2（agent#202）：DeltaAggregator.Response() 回填已累计 Usage——
  流式轮次从「用量未知」变「有上报」；traceproj 只从 RoundStart 事件聚合
  usage，delta 广播事件不进其分派集 ⇒ 无双计；非流式路径逐字不变
- obs v0.12.0：traceproj 数值身份收敛 + usage 负值钳 0——本仓 run_id/call_id
  全字符串形态，判定口径不变；WithMaxSessions/Vacuum 不接：Collector 治理走
  宿主显式 Reset，自动 LRU 会改变读面语义（不告而删）
- guardx v0.33.0/0.33.1：permgate 派发解包段面变宽（本仓无直接 import，间接
  面随全量测试绿）+ logredact Masker 容量上限（本仓只走 Redact 规则族，不经
  Masker）+ fence.EscapeUntrustedSingleLine 新习语（本仓无手抄消毒点可收编）
- tools v0.20.0（BREAKING）：cmdpolicy 空规则集构造期报错——本仓只消费
  tools/harness 与 acpx/codexparse（本范围零改动），不命中
- workflow v0.11.7：取消宽限 timer 泄漏修复 + SwitchFlow Case 重复 key Warn
  留痕——本仓三键互异（run/skip/error），无触发面
- bridge/llm v0.27.3（llm#266）：SkipCallbacksUsage 双计防线——agent v0.18.3
  的 agentrun 流式路径自动打标，宿主无感；本仓不经 port.Chain，退避曲线与
  错误前缀归族两处行为变更均不触达
- eino v0.9.23 仍为最新稳定版（v0.10.x 全是 alpha，不取）
- 站点：pitfalls.json kernelFloor→v0.99.3，生成页重生成（packages/llms/pitfalls
  三投影随依赖面与地板行同步）；kernel 契约面门禁、生成页 --check、链接门禁
  全绿


- 文档(release)：v0.21.1 发版准备——三条恢复契约修复（#233/#234/#235）+ 站点版本表刷新

- CHANGELOG：新增 v0.21.1 段（#233 分派判据改为「本轮输入是否已 commit 进历史」/
  #234 异步审批路径补齐工具事件配对/#235 Pending 读挂起态改走 Resume），段内容由
  家族工具 matrix-tools/scripts/gen_changelogs.py（--next-version v0.21.1）生成，
  本地以覆盖级判据自检 ✓（内容不缺，允许有手写补充）；
- site/src/reference/releases.md：新增 v0.21.1 行；
- site/src/.vuepress/public/llms.txt：已发布版本计数 33 → 34，最新 v0.21.1。
Refs yi-nology/goagent-runtime#233 yi-nology/goagent-runtime#234 yi-nology/goagent-runtime#235

- 文档(site)：生成页按实测重算——agentloop/cluster 包行数随本次三条修复更新

site/src/reference/packages.md 与 site/src/.vuepress/public/llms.txt 是生成物
（npm run gen:reference）——本次新增导出符号 agentloop.InputCommitted、并改写
cluster 的分派面 ⇒ 两处包行数实测变化 ⇒ 重算。
判据：CI 的「站点构建（生成页同步 + 链接门禁 + 构建）」判生成物与仓库事实同步
（不同步即红）。


## [v0.21.0] — 2026-12-12

### 新增(pgstore+sqliteadapter)：快照存储逐字保真 SchemaVersion，五个 StoreCAS 接入点接 sidetest.RunCAS（#229）

- 两张快照表各加 schema_version 列（NOT NULL DEFAULT 0）：pgstore 沿用 EnsureSchema 的幂等 ADD COLUMN IF NOT EXISTS；sqliteadapter 新增幂等补列（PRAGMA table_info 判缺后 ALTER，与建表同事务）——旧库不补列的话新 INSERT 会在运行期报 no such column
- SaveIfNewer / Load 带上版本位；越界行（只可能来自库外写入）报错而不窄化回绕
- 接 kernel 共享契约套件 RunCAS（8 场景含 version_roundtrip）：storage 内存实现 / sqlitestore 绑定 / sqliteadapter / pgstore / examples/reference-runtime
- 旧库补列用例各一条（补列幂等 / 既有行读回版本位 0 / 带版本位往返不丢 / 旧写入形态落默认值）；变异自证：拿掉版本位读取，套件与旧库用例同时判红
- 真 PostgreSQL 验证：make integration（pgstore 契约套件 + cluster 高可用集成）全绿

### 修复(workflow)：转移表闸接住 MustTransition 返回值 + 闸路径过表（#228）

G① 收编后的转移表闸实际是静默 no-op：MustTransition 不 panic（kernel#694），
返回值未接 ⇒ 非法迁移被静默吞掉；闸节点三条真实写入路径在 kernel 表里全非法。
本单第一层（kernel v0.98.0 三条决策终态边落地后承接）：
- transitionNodeLocked 接住 MustTransition 返回值并带上节点身份上抛
  （fail loud；不在锁内 panic——panic 会跳过 Unlock）；自环（from==to）
  判幂等不写不报（子流程再次挂起 / checkpoint 恢复重入）。
- 闸批准走 approved 中转：waiting_approval→approved→succeeded
  （单跳被 faultmatrix「接管方跳过审批」探针钉住，kernel#689/#716）。
- 直写点收编：gate.go finishSucceededNode、exec.go recordSkipped 改走 helper。
- 补转移闸用例：合法路径放行 / 构造非法 from/to 必红 / 自环幂等 /
  闸节点五条决策路径状态面断言（批准 / 拒绝 abort / 拒绝 FailSkip /
  超时 / 退回）/ 子流程再挂起自环。
- 引入 errcheck（v1.30.0）进 make check 与 CI——「返回值未接」是它的本职。
- kernel 地板抬到 v0.98.0；site 生成页与坑表 kernelFloor 同步。
Refs #228

- 构建(deps)：kernel 地板 v0.98.0 → v0.98.1——v0.98.0 的 tag 已作废删除（#228 收尾）

- 背景：kernel v0.98.0 的 tag 因发版门禁（区间混装提交）作废未发布，远端
  tag 已删除、号已进 sumdb 不可复用，实际首发是 v0.98.1（kernel CHANGELOG
  版本号说明）。#231 抬地板时 v0.98.1 尚未发布，main 停在已删除的
  v0.98.0 上——代理缓存尚可解析，但缓存淘汰后 go mod tidy 会失败。
- 三处 go.mod（主模块 / bridge / artifactstore/s3）→ v0.98.1；bridge/s3
  此前还在 v0.97.0，随批追平（升级流程三处同抬的家规）。
- site/data/pitfalls.json 的 kernelFloor 与三份生成页同步（gen:reference）。
- v0.98.0 → v0.98.1 内容差异仅 CHANGELOG/README 版本串（历史重排说明），
  生产代码逐字节一致；对本仓零 API 影响。

- 构建(deps)：kernel 地板抬到 v0.97.0（#229）

- 三处 go.mod（主模块 / bridge / artifactstore/s3）kernel v0.95.0 → v0.97.0；go 指令随之 1.27.4 → 1.27.5（kernel v0.97.0 的下限）
- v0.96.0 / v0.97.0 对本仓全是 additive：既有测试全绿，无 API 迁移
- site/data/pitfalls.json 的 kernelFloor 与三份生成页同步（gen:reference）


- 文档(release)：v0.21.0 发版准备——CHANGELOG 转移表闸修复段（#228）+ kernel 地板 v0.98.1（#232）+ 站点版本表刷新

#228 的实现已由 PR #231 合入 main，但落在 tag v0.20.0 之后，尚未进入任何发布
版本 ⇒ 本版补发。转移表闸此前是静默 no-op（MustTransition 返回值未接，实测
26 次非法迁移被静默放行），修后非法迁移 fail loud，闸节点三条真实路径改走
合法过表（依 kernel#689 裁决）。
- CHANGELOG：新增 v0.21.0 段（#228 修复段 + #232 地板段）；
- site/src/reference/releases.md：新增 v0.21.0 行；
- site/src/.vuepress/public/llms.txt：已发布版本计数 32 → 33，最新 v0.21.0。
Refs yi-nology/goagent-runtime#228

- 文档(release)：v0.21.0 发版准备——CHANGELOG 转移表闸修复段（#228）+ kernel 地板 v0.98.1（#232）+ 站点版本表刷新

#228 的实现已由 PR #231 合入 main，但落在 tag v0.20.0 之后，尚未进入任何发布
版本 ⇒ 本版补发。转移表闸此前是静默 no-op（MustTransition 返回值未接，实测
26 次非法迁移被静默放行），修后非法迁移 fail loud，闸节点三条真实路径改走
合法过表（依 kernel#689 裁决）。
- CHANGELOG：新增 v0.21.0 段（#228 修复段 + #232 地板段）；
- site/src/reference/releases.md：新增 v0.21.0 行；
- site/src/.vuepress/public/llms.txt：已发布版本计数 32 → 33，最新 v0.21.0。
Refs yi-nology/goagent-runtime#228


## [v0.20.0] — 2026-12-12

### 新增(workflow/pipeline)：G① 状态写收编 statemachine 转移表 + pipeline Classify 收编（kernel v0.95.0 / #678 / #656-K）

- workflow: transitionNodeLocked/enterRunningLocked helper——9 个 nodeStatus
  写点统一过 kernel statemachine 转移表（absent=created；running→skipped/
  created→failed 边随 v0.95.0 合法化）；runAttempts 入口起跑物化
  running（恢复重入幂等跳过自环）；闸恢复 materialize approved→running
  （kernel 设计路径，waiting→succeeded/failed 的闸节点直落分歧记录 #656）
- pipeline: Outcome 分类单源 sideeffect.Classify（contended 双形态/未定义
  不盲调两条 kernel 语义知识归词表主人）；文案映射与 contendedObservation
  留宿主（补 #210 漏网的 contended 委托——A 线脚本断点漏网实测发现）
- 地板：kernel v0.92.0 → v0.95.0；pitfalls kernelFloor 对账 + 生成页重生成
- S1 语义锚随 state.go import 插入重定位（72→73）

### 新增(agentloop/pipeline)：未施加类观察与 force-final 文案收编上游（guardx#237 / promptx#143）

- denyObservation/budgetDeniedObservation/contendedObservation →
  toolfail.Observation（guardx v0.32.0 单源件；措辞逐字不变=兼容基线，
  词表外不猜）
- defaultForceFinalPrompt → promptx/steering.ForceFinalPrompt（v0.12.0；
  宿主注入面不收窄：自定义优先、未注入回落缺省）
- 地板：guardx v0.31.0→v0.32.0、新增 promptx v0.12.0 + 站点依赖面投影重生成

### 新增(externalharness)：进程事实判据收编 tools/harness（tools#226 单源件）

- applyProcessFacts/synthesize 委托 harness.ApplyProcessFacts/Synthesize：
  三条不可协商（超时不是完成/取消不是完成/截断不是完整成功）判据内核
  单源上游；受管辖四字段经 Draft 视图覆盖，宿主专属字段原样保留
- joinReason/tail 骨架委托；delegate 类型与强判据读取面留宿主
- 顺带修齐 cli.go/codex_parse.go 的 import 排序（gofmt）
- 地板：oagentkit/tools v0.19.0（harness 单源件）+ 站点依赖面投影重生成

### 新增(trace)：核心层级投影单源收编 obs/traceproj（obs#142 下沉件的宿主接入）

- Collector 拆双源：核心层级状态（Run/Turn/ToolCall 归拢、call_id 配对
  计时、usage 真零/未上报双计数、终态挂起收口）单源 traceproj（词表注入
  本仓冻结面 ADR-0011 六词）；宿主专属扩展（Steps/Artifacts/Approvals/
  Handoffs/Costs/ExecutionUsage/身份）留 ext 原对象累积——workflow.go/
  execution.go 的投影函数零改动
- workflow 终态收口（RunFinished 的 Status/Error/EndedAt）与核心
  session_status 语义同形 → 合成事件喂核心；RunStarted 只写不收口，
  物化层 ext 非零覆盖
- 读面统一 materialize：核心打底 + ext 非零覆盖（StartedAt 恒取首任意
  事件时刻，与旧语义逐字一致）
- 地板：新增 oagentkit/obs v0.11.1（usage 真零口径——runtime usage_test
  全上报判定实测暴露并已上游修复）
- 测试零改动全绿（trace/execution/workflow/usage 四文件原样通过）

### 修复(containerbackend)：墙钟预算 watcher 六份同形收成包内单源（#218）

runtime#218：containerbackend 的墙钟预算 watcher 此前有六份逐字同形的复制体
（docker / dockersession / k8sjob / k8sjobsessionexec / opensandbox /
opensandboxsession）——每份各自维护「cancel 与 kill/close 的先后」这一处易错
面（dockersession.go 的实录：cancel 与 close 的竞态会误判成传输故障）。六份
复制体 ⇒ 六处各自漂移。
本 PR 把形态收进 containerbackend/wallclock.go 的 startWallClock：
WithCancelCause 派生 runCtx（cause = errWallClock ⇒ 预算到点可判）、GoSafeLabeled
起 watcher goroutine、deadline > 0 才设定时器（没有墙钟就没有定时器——只听
取消）、到点执行 Fire、调用方取消时执行 Cancel、收口 stop 取消并等 watcher
停下（不留野 goroutine、不漏 timer）。六处改指，到点动作**逐字不变**：
- docker：先杀再取消（容器已被 SIGKILL 之后才把墙钟判据定案）；
- dockersession / k8sjobsessionexec：先取消再关流/关连接（读侧醒来即见已定案
  的判据）；调用方取消时也关流（读侧不随 ctx 取消传播）；
- k8sjob：先取消再删 Job（删除会让并发中的 await GET 返回 not-found）；
- opensandbox / opensandboxsession：到点只取消（沙箱销毁在调用方 defer 里）。
判据（containerbackend/wallclock_test.go）：两种真实存在的竞态序各钉一条
（「先取消再动作」时 cause 已是 errWallClock；「先动作再取消」时 cause 尚未
定案）、没有墙钟就没有定时器（父 ctx 取消才触发取消动作）、收口后 watcher
停下（长墙钟也不在收口后触发到点动作）。
实现注记：动作**拿到派生 ctx 与 cancel**，不靠闭包捕获外层变量——watcher
goroutine 与调用方并发跑，捕获「调用方随后还会改的变量」= 数据竞态（本轮
实测：docker 路径 ctx 会被重新赋值，捕获即触发 -race 报红）。
配套：站点生成物重生成（packages.md / llms.txt，生产行数随本轮变化）。
判据边界未动：预算强制兑现的判据本体（到点即收、cause 传递、预算用尽不是
引擎故障）归 kernel；本 PR 只收本包内的形态与竞态序。kernel 侧回评（预算
执行器判据原语）不在本仓范围。
Refs: yi-nology/goagent-runtime#218

### 修复(runtime)：收场上下文/轮询/摘要/所有权收编上游已发布原语

runtime#216：artifactstore/localfs 的读路径摘要改 encoding.Sha256Tee（tee 到
io.Discard ⇒ 只要摘要不要副本），删 crypto/sha256 + encoding/hex 两个 import；
摘要值与既有 fixture 逐字一致（写路径早已是同一原语）。
runtime#217：workspace 与 control 的 casRetryCfg 逐字双胞胎并成一份——新包
internal/casretry 收「重试次数 4 / 零退避 / 只对哨兵重试」的口径，各包只带
自己的 ErrStale 进来；上游 oekit/concurrency 补哨兵预设构造子后整体改指。
runtime#219：containerbackend 的收场上下文 11 处两步拼装
（context.WithTimeout(context.WithoutCancel(ctx), 10s)）改
async.DetachedWithTimeout，另 8 处裸 WithoutCancel 改 async.DetachedContext
——收场上下文不再裸奔（values 与观测富化随行）。当前仓未注册 context
enricher ⇒ 行为与改前逐字一致，接入 tracing 后自动带上富化。
runtime#220：containerbackend 的三处手写轮询（OpenSandbox 就绪等待 / K8s Job
终态等待 / 会话 Pod 就绪等待）接 retry.Poll，手写的 pollSleep（NewTimer +
select）删除；超时/取消的结论与文案逐字不变。K8s Job 终态等待本身不设独立
截止（上限由 ctx 给：墙钟 watcher / 调用方取消）⇒ timeout 给哨兵值。
runtime#221：workflow.RunOwner.acquire 的手写 ErrRunTaken 轮询接 retry.Poll
（用尽或被取消仍返回最后一次的 ErrRunTaken，判据不换面）；lease.Release 的
裸 WithoutCancel 改 async.DetachedContext（保 values）。
配套：新增生产包 internal/casretry ⇒ api-lifecycle.yaml 同步登记（双向判据）；
站点生成物重生成（packages.md / llms.txt，生产行数随本轮变化）。
判据：internal/casretry/casretry_test.go（表驱动：哨兵判定/重试次数/零退避/
两哨兵互不串味）。既有收场与等待用例全绿。
Refs: yi-nology/goagent-runtime#216
Refs: yi-nology/goagent-runtime#217
Refs: yi-nology/goagent-runtime#219
Refs: yi-nology/goagent-runtime#220
Refs: yi-nology/goagent-runtime#221

### 修复(cluster)：SSE 应答收编 sse.Responder + 重连收编 async.Supervise

runtime#215：cluster.DeltaStreamServer 的手写 SSE 应答收编 oekit/pkg/sse——
游标判定改 sse.ParseCursor（非法游标 400 fail-closed，不再静默按 0 全量回放
＝一次昂贵的误回放），响应头四件套与写帧/心跳/去重归 sse.Responder（心跳
注释帧在场，防反代/负载均衡掐空闲长连接）。回放与推流仍读同一个 PG 事件面、
同一 id 序。
runtime#222：cluster.DeltaStreamClient.Run 的固定 1s 退避重连接
async.Supervise（指数退避 1s→30s + 连续失败上限 + 放弃钩子）——固定退避在
控制面抖动时退化成同步重连风暴；旧注释承诺的「多次失败后返回最后一次错误」
此前并不存在（实现里只有 ctx 取消出口、没有失败上限），现由连续失败上限兑现。
判据：cluster/deltapush_sse_test.go（不依赖 PG，合成数据面替身）——
游标判定表驱动（query 优先 / 头回退 / 非法一律判红）、非法游标 400 且不触发
读面、回放按 id 升序且心跳帧在场、连续失败达上限即放弃并返回最后一次错误、
退避指数增长。
Refs: yi-nology/goagent-runtime#215
Refs: yi-nology/goagent-runtime#222

### 修复(deps)：go.sum 补 obs/traceproj 条目 + 站点投影重生成（rebase 后暂存未提交的修正）

- 57413af

### 重构(runtime)：internal/ident 随 stringx 收编删除——判据改指 oekit/pkg/stringx（#223）

下游要做什么：
- **依赖地板抬高**：github.com/oekit/pkg v0.76.0 → v0.78.0（stringx.FirstNonEmpty /
  stringx.CheckLabel 自 v0.78.0 起提供）⇒ **必须 go mod tidy**。
- 身份串判据**逐字不变**（空串 / 含首尾空白 / 含换行或 NUL 一律拒收）：判据单源从
  internal/ident 迁到上游 stringx.CheckLabel。
- ⚠️ 一处可观测面收窄：失败文案由「哪一条判据不过」（如「含首尾空白」）统一成
  「身份串不合法」——上游把三条判据收敛成同一个哨兵 stringx.ErrInvalidLabel，本仓
  不再复刻一份「哪一条判据不过」的分类（那会把判据抄成第二份）。判定的接受/拒绝
  集合与哨兵映射（workspace.ErrInvalidSpec / profile.ErrInvalidProfile）不变。
- internal/ident 包删除（含 CheckName / NameError / FirstNonEmpty）；api-lifecycle.yaml
  同步摘除登记；站点事实页按生成器重新生成。
- 判据冻结用例随迁：workspace / profile 各补一条用例，把拒绝集合逐条钉住（空串 /
  全空白 / 首尾空白 / 换行 / NUL）+ 哨兵映射。
判定等价性核对（实跑）：ident.CheckName 与 stringx.CheckLabel 的接受集合逐条一致
（空串、"   "、" a"、"a "、"a\nb"、"a\rb"、"a\x00b" 全拒；其余全收）。
依赖地板：仅 github.com/oekit/pkg 一条（v0.76.0 → v0.78.0）。

### 重构(chat)：退为中立数据面的别名接缝层（ADR-0021 / agent#193 大档）

- 10 个别名（Message/ToolCall/ToolSpec/Delta/ToolCallFragment/Usage/
  ChatResponse→msg.Response/DeltaAggregator + Role/DeltaKind 转出常量）
  ——别名与定义同一类型，17 个消费文件、checkpoint 快照形态、bridge
  适配器零改动
- ChatRequest/Model 留守本包（ADR-0003 接缝判据不变：chat.Model 仍是
  唯一模型窄接口）
- chat/stream.go 删除——归并器定义与判据单源 agent/msg（契约测试
  留本包作别名接线覆盖：chat.DeltaAggregator 行为逐字等价）
- Usage canonical 五字段随单源生效（CachedTokens/ReasoningTokens 补齐，
  止住口径分叉；全仓 Usage 字面量均为有键形态实测无破坏）
- 地板：oagentkit/agent v0.17.1 → v0.18.0 + 站点依赖面投影重生成

- 杂务(deps)：与 #210 的 guardx/promptx 地板合并 + 生成页重生成（rebase 三方地板共存）
- 杂务(site)：ADR-0009 修订注记的站点投影重生成
- 杂务(site)：gen:reference 重生成（go.mod 新增 oagentkit/obs 后的依赖面投影）

- 文档(site)：生成页重生成（releases.md 版本表入 v0.20.0 + llms.txt 同步）
- 文档(deploy)：补录非 kind 真实集群验证——schema dry-run + 滚动/排空宽限期量纲（#180 收尾证据）

在独立 ARM64 三节点 k3s v1.37.2 集群（非 kind，临时命名空间，事后清理）复验：
- schema：cluster-node / pdb / hpa / postgres 四清单 `kubectl apply
  --dry-run=server` 全部被 API server 接受（kind 之外的第二形态）；
- 滚动更新：stand-in 承载同款 tgps=90 / preStop 5s / 应用侧 60s 排空——
  新副本 ~5s Ready，旧副本 ~75s 自然退出（缺省 30s 宽限会在 30s 处
  SIGKILL，`tgps ≥ 排空预算 + 余量` 在真集群兑现）；
- 缩容 2→1：被缩副本走完整 graceful 路径（~71s 退出），无截断。
运维观察：`rollout status` 在新副本 Ready 即报完成、旧副本排空在后台继续
（5s 报完成 vs 75s 退净）——验收「滚动不丢在途」须同盯 Terminating 退净时间。
未覆盖沿用并收窄：真 Pod 内 CloseGraceful×PG 租约接管（需真实镜像 + 集群内
PG）、PDB 驱逐闸与 HPA 真实伸缩（需 node drain / adapter，避免波及共享集群）。

- 文档(adr)：ADR-0009 加 ADR-0021 修订注记——归并器定义迁 agent/msg，四条决策不变（文档指路门禁：退役路径去死链）
- 文档(adr)：ADR-0021 补 Response 形状随归并器出口迁移（chat.ChatResponse 别名之——agent 仓不能反向 import 的必然推论）
- 文档(readme)：chat 包行同步 ADR-0021 别名接缝层结论
- 文档(adr)：ADR-0021 中立消息面归 agent 仓与 chat 别名接缝层（修订 ADR-0003/0009 类型面归属，agent#193 大档裁决）

## [v0.19.0] — 2026-12-10

### 新增(externalharness)：真二进制验收矩阵 + 门禁（runtime#174）

把「纸面兼容矩阵」推进为**可机械校验的六维度验收矩阵**：执行 / 流式 /
续跑 / 取消 / 沙箱 / 对账 × 通用 CLI / Codex / Claude Code / OpenCode。
矩阵（docs/EXTERNAL-HARNESS.md §4）每格只有两种形态：
- 用例指针（必须同时标证据等级：真二进制 / 真进程 / 协议面 / 接缝面）；
- 显式 Unsupported（必须写原因）。
**证据等级就是裁决**——没有真二进制证据的格子不许升 ✅，协议面 / 接缝面
与真二进制在表里一眼可分，纸面支持无处藏。
新增交付物：
- externalharness/claude_real_test.go：Claude Code 真二进制健康探测。
  未安装即 t.Skip 并打印起法（不伪造「已验证」）；只跑版本 / 健康探测，
  **不发模型请求**；协议未验证 ⇒ Build/Parse 一律报错，绝不伪造解析成功。
- scripts/check-harness-matrix.sh：矩阵门禁。逐格判「指针 + 证据等级」或
  「Unsupported + 原因」→ 核指针指向的测试函数真实存在 → 核真机起法写进
  文档；判据跑不起来（文档缺失 / 表解析不出）同样判红。带 --selftest：
  造好样例与 5 个坏样例（空格子 / 假指针 / Unsupported 缺原因 / 缺证据
  等级 / 缺维度行）自证判红，临时文件落在 mktemp 目录、跑完即删、仓内零残留。
- .github/workflows/ci.yml：接到既有 test 作业尾部（**加 step 不加 job**，
  避免 required checks 自锁）。
矩阵里的真实结论（不拿合成事件冒充真机）：
- 通用 CLI 执行格是唯一「真二进制」格（sh + python3 真子进程）；
- Codex / Claude Code 的真二进制验收目前只有版本与健康探测过了真机；真实
  模型调用（执行 / 流式 / 续跑 / 取消）需宿主凭证与外网 ⇒ 本仓 CI 不做，
  相应格如实标 Unsupported；
- OpenCode 本机无真二进制、无协议适配器 ⇒ 整行 Unsupported；
- 取消 / 对账 / 沙箱 的语义属 Executor 与容器 Runner 面（与执行体无关），
  按此标注证据等级，不把接缝面说成真机。
main（commit fb70888，issue 已关闭）：四格（每格真 PG + 内存对照）——
Gate 恢复 × workspace Reattach 竞争耗尽 / 控制面 RerunFrom × 产物记录读
失败 fail-closed / Rerun × 控制指令陈旧 rejected_stale / 三者同拍叠加，
每格断言终态 + 事件面 + 快照可续跑，并负向断言无 goroutine 泄漏、无静默
成功。本分支基于 main，天然含该成果，不重复实现。

- 杂务(site)：gen:reference 重生成（v0.19.0 待发版段入版本表）

CHANGELOG 预写 v0.19.0 后，站点的两处版本事实随之变化：
- site/src/reference/releases.md：版本表加 v0.19.0 行；
- site/src/.vuepress/public/llms.txt：「已发布版本 30→31，最新 v0.18.0→v0.19.0」。
由 node site/scripts/gen_reference_pages.mjs 重生成（生成物不手改）。
CI 判据 `node site/scripts/gen_reference_pages.mjs --check` 本地复算通过。
Refs: yi-nology/goagent-runtime#205

- 杂务(site)：gen:reference 重生成（ci.yml 加门禁 step + 修 #192 遗留的生成页漂移）

两处变化，都是生成器的机械投影，不手改：
- site/src/reference/gates.md：test 作业多了一个 step（外部 Harness 验收
  矩阵门禁），作业清单随之变化。
- site/src/reference/packages.md 与 site/src/.vuepress/public/llms.txt：
  runtime 包生产行数 948 → 949。**这处漂移是 origin/main 上已有的**
  （PR #192 合并后没重跑生成器），不修的话 site 作业在 main 上本来就是红的。
生成器口径：node site/scripts/gen_reference_pages.mjs --check → 25 个产物
与仓库事实同步。


## [v0.18.0] — 2026-12-10

### 新增(deploy)：cluster 多副本的 Kubernetes 部署参考实现（runtime#180）

参考实现非能力包（沿 examples/worker-runtime 口径）：机制面在 cluster
（认领/租约/接管/排空判据全部来自 kernel taskboard），本目录演示「这套
正确机制在 k8s 上怎么部署」：
- examples/cluster-k8s：参考节点——SIGTERM ⇒ CloseGraceful 排空（预算内
  退出 0 / 超预算如实退出非 0）、/healthz//readyz（排空翻 503）/metrics-lite
  （任务板可领数 = HPA 伸缩信号取数样例）；goroutine 走 async.GoSafeLabeled
  （裸 go func 内 panic 无法 recover，门禁判据同款）；
- deploy/：Deployment（terminationGracePeriodSeconds 90 ≥ 排空预算 60s +
  余量）+ preStop 摘流 + PDB（minAvailable）+ HPA（External metric
  gak_ready_tasks）+ kind 三节点配置 + Dockerfile（非 root uid 10001）；
- deploy/README.md：CloseGraceful 对接三处、kind 复跑步骤、伸缩信号口径、
  节点池 ↔ RemoteConfig 能力映射、实测记录（§2.1）。
kind 实测（记录见 deploy/README.md §2.1）抓出并修复两个 pgstore 真缺陷：
1. **并发首发竞态**：2 副本同时起进程、并发 EnsureSchema 撞 PostgreSQL
   并发 DDL（pg_type 唯一索引冲突 23505，IF NOT EXISTS 挡「表已存在」
   挡不住「正在建」）⇒ schema 级咨询锁（pg_advisory_xact_lock，锁键含
   schema 名：CI 并行用例各建各的互不阻塞）；
2. **自定义 schema 无人预建**：EnsureSchema 原契约要求 schema 已存在
   （3F000 no schema has been selected）——k8s 部署自定义 GAK_SCHEMA
   没有人先跑 NewSchema ⇒ 契约改为「缺 schema 就地补建」（幂等，锁内）。
回归：pgstore.TestEnsureSchemaConcurrentFirstBoot（8 路并发对不存在
schema 全部成功 + 收口可用性探针）；真 PG 全套 + 全仓 test 双形态绿；
api-lifecycle 登记 examples/cluster-k8s（Experimental，教学面）。

### 新增(cluster)：SSE 增量推送参考传输——先补后推 + 断线降级补读（runtime#178）

跨网段增量传输此前显式留白（deltabridge/machine：长连接归宿主）。宿主各写
一套推送必然各判一套——「从哪个游标起补、补读与实时流怎么衔接、重复投递
怎么去重」是判定语义，收一份参考实现：
- DeltaStreamServer：SSE 端点，同一个 PG 事件面的长连接视图——从消费方
  已确认游标起先补后推（同一 id 序，顺序有界）；
- DeltaStreamClient：幂等去重（sessionID, 事件 id）+ 游标持久化回调
  （pgstore.TailCursors 形态）+ 断线自动重连与降级补读（与长连接同一源）；
- 拉取式派发仍是主路径：长连接只是共享事件面的视图，不可用即降级，派发面
  零变化。
真 PG 判据（不丢不重）× 变异反向验证三条全红：
- 无损续跑（先补 3 片 + 后推 3 片 = 恰好各一次）；
- 确认单次故障 ⇒ 重连重放不丢片不重投——本用例抓出并钉死一个真 bug：
  游标曾写成 id+1（「下一个未读」）而 DeltaBridge.Read 是排他读
  （id > cursor，「最后已见」）⇒ 重连窗口静默跳过一片；
- 消费回调单次失败 ⇒ 未送达的片撤销去重标记、重连必须再投（否则被去重吞）；
- 对端重放同帧 ⇒ 去重恰一次（手写 SSE 桩构造重复帧，变异可红）。
文档指路四处收口（deltabridge/machine/README/EXTERNAL-HARNESS）：宿主自建
传输的最小判据清单成文，参考实现可整体替换。
* chore(site): gen:reference 重生成——cluster 包行数随 deltapush 传输参考同步（#178）

### 修复(api-lifecycle)：examples/cluster-k8s 的 since 改 v0.18.0——原值指向已发布版本

原值 v0.16.0 是本 PR 起草时的「下一个待发版版本」；v0.16.0 与 v0.17.0 现已发布，
而 examples/cluster-k8s 首个随 v0.18.0 发出 ⇒ since 留在 v0.16.0 会对外谎报
「该包自 v0.16.0 起存在」（消费方按 manifest 回查 v0.16.0 的树根本找不到它）。
包注释里的定级版本同步改 v0.18.0（判据只认级别，版本是给人读的真相）。

- 杂务(site)：gen:reference 重生成——pgstore 行数随 EnsureSchema 咨询锁同步（#180）

- 文档(changelog)：补 v0.18.0 待发版段（cluster k8s 部署参考实现 + SSE 增量推送）

v0.18.0 发版前的版本节预写（生成器口径）：gen_changelogs.py --next-version v0.18.0
取 v0.17.0 之后的全部提交渲染，v0.17.0 及更早的段**逐字保留**（含手写
「本版概览」与逐条说明——生成器的规范渲染里没有这些手写行，整体覆盖会把
已发布版本的发布说明洗掉）。
本段收进：
- 新增(deploy)：cluster 多副本的 Kubernetes 部署参考实现（runtime#180）——
  examples/cluster-k8s 参考节点 + deploy/ 清单（Deployment/PDB/HPA/kind），
  连带 kind 实测抓出的两个 pgstore 真缺陷修复（并发 EnsureSchema 咨询锁 /
  缺 schema 就地补建）。
- 新增(cluster)：SSE 增量推送参考传输——先补后推 + 断线降级补读（runtime#178）。
- 修复(api-lifecycle)：examples/cluster-k8s 的 since 改 v0.18.0。
- 文档(api)：Stable 晋级路线与 1.0-RC 冻结清单（runtime#183）。
站点同步：site/src/reference/releases.md 版本表加 v0.18.0 行；
site/src/.vuepress/public/llms.txt「已发布版本 29→30，最新 v0.18.0」
（npm run gen:reference 重生成，25 个产物与仓库事实同步 ✅）。
本地验证：gen_changelogs.py --repo goagent-runtime --next-version v0.18.0
--check ✅ 覆盖完整（内容不缺，允许有手写补充）；
gen_reference_pages.mjs --check ✅ 25 个生成产物同步。

- 文档(api)：Stable 晋级路线与 1.0-RC 冻结清单（#183）

* docs(api): Stable 晋级路线与 1.0-RC 冻结清单（runtime#183）
- docs/API-STABILIZATION.md：
  - 晋级判据四条（P1 语义收敛窗口 / P2 契约套件 / P3 真实消费面≥2 /
    P4 定级理由改写为承诺面）——机械形态逐条给出，缺一即暂缓
  - 40 包逐包评估：首批候选（artifactstore SPI/storage/pgstore/sqliteadapter，
    P2/P3 已备）+ 暂缓包全部给不晋级理由（workflow/agentloop/cluster/
    runtime 语义收敛窗口未起算等）
  - RC 冻结清单三档：包面（examples/internal 不进）/ 符号面（go doc
    快照入档，Stable 删改导出即红）/ 数据面（快照格式/PG schema/事件
    载荷键——与包面判据分立，各自兼容测试钉住）
  - 发布判据：1.0-RC checklist + GA 一个 minor 等待窗口
  - Deprecated 政策：替代符号必填（给不出 = 死代码直接删）、一个 minor
    删除窗口、替代符号存在性判据登记 matrix-tools verifier 侧跟进
    （执行面归判据主人，本仓不复制）
- api-lifecycle.yaml 注释登记晋级路线指针（schema 不动，verifier 兼容）
- 本文件的机器对账点写明：包集对账归 verifier；政策文不受机器管（改前手算）
* docs(gates): doc-path 豁免登记 docs/api-surface-v1.0.md（#183 §4 晋级评审产出物，落盘前指路合法）


## [v0.17.0] — 2026-12-09

### 新增(cluster)：租户维度限流、两级配额与租户公平消费（#179）

* externalharness: codex 协议判定收编 acpx/codexparse（tools#225 单源件）
- scanCodexEvents 委托 codexparse.Scan（会话多键名/消息多形态/失败分类/
  用量别名 + total_cost_usd 不冒充用量/坏行码点对齐，判据单源上游）
- 本地 codexSession/codexMessage/codexFailure/codexUsageCounts/collectText/
  truncateText 及其测试删除（契约测试单源在 codexparse 包）
- 本函数只剩 whole-output 收拢政策（逐字段取最后非零值）+ delegate 映射
  与完整性判定（runtime 侧强判据保留：部分产出不冒充完整成功）
- 地板行 tools v0.18.0 随上游 tag 落地补 tidy
* feat(cluster): 租户维度限流、两级配额与租户公平消费（runtime#179）
两级判据（kernel QuotaStore 单源，不另写限流器）：
- 先全局池（QuotaResource）后租户池（tenant:<id>:<resource> 键形，同一
  QuotaStore 分账）；任一不足整单归还、不留半单（不超卖）
- 拒绝原因可判且封闭词表：QuotaRejectGlobal（该扩容）vs QuotaRejectTenant
  （调租户限额或等下一拍）；配额存储故障不是拒绝——错误上抛
- 无租户声明（Task.Tenant 空 = 默认命名空间）只走全局池——既有单租户
  配额行为逐字不变（零回归）
观测与公平：
- OnQuotaRejected 回调把拒绝（任务+租户+可判原因）交宿主进事件面
- TenantFair（默认关）：批量认领候选按租户欠账排序消费（kernel
  FairPicker 交错语义原样——首现序即消费优先级，不另写「谁欠最多」的
  第二份判据）；欠账副本本地记账（进程内互斥），跨副本公平由宿主
  持久化 Served（包级边界写明）
租户上下文贯通：TaskIdentity/GateIdentity（#63）已有缝，本条不重复装配。
测试（含变异反向验证，2 条全打红）：
- 租户 A 占满自己的池 → A 新任务租户池拒（原因可判）且全局不留半单、
  B 不受影响；全局先判顺序确定；无租户声明零回归；故障上抛
- 公平序确定性序列：欠账深的先出、欠账追平方向可判（B=4>A=3 时 A 反超）
- 修复过程钉住一个真 bug：FairPicker 的 Pick 按欠账比选人，直接当序数
  分配会重复选同一租户——改为交错模拟取首现序（判据单源不复制）
- 全量 cluster + pgstore（真 PG）绿

### 新增(pgstore)：归档/GC 判据与出口 + 保留期时戳列（#181）

#173 已由 main 的 #190（feat(pgstore,cluster): ReadyBoard.ClaimReady 就绪索引
单查询原子认领）落地，本 PR 不重复实现（同一包两个 ClaimReady 会直接冲突），
只带 #181 的执行历史归档与 Artifact GC。
- docs/RETENTION.md：三类面（事件 / 快照 / 任务行）的保留判据成文，判据给出
  具体字段与判定条件（可机械执行，不是靠自觉），并写明血缘感知 GC 判据、
  可达性检查与删除形态。
- artifactstore/gc.go：产物回收判据（引用它的运行/会话全部终态且已归档）+
  血缘可达性检查参考实现；说不准一律 fail-closed（悬空引用 / 持有者读不出 /
  无人持有 / 血缘成环）。
- artifactstore/localfs：墓碑面参考实现（Tombstone / TombstoneRecord）——内容
  字节回收、登记信息留墓碑，读面不假装还在（ErrNotFound），对账可回查。
- pgstore/archive.go：增量归档出口（按游标批量导出 + 清理，幂等可重跑），游标
  形态与 eventbus 尾随游标同款；事件面清理额外受「安全压缩点」闸约束（未消费
  窗口不动；没有登记消费者 ⇒ 一行都不清）。
- pgstore/archive_test.go：真 PG 用例——导出幂等、清理不破坏活跃运行、重跑不
  重复、对账可回查、归档后读面降级（不假成功）、缺省不开启 / fail-closed。
- pgstore/schema.go：新增幂等迁移（pgref_archive_cursor / pgref_archive_tombstone
  两张表 + 任务行/快照行的 updated_at 时戳列）；只补列不重置既有数据。
默认不开启：归档出口与 GC 由宿主显式装配，未装配 ⇒ 一行都不删、没有任何表被
写。未改任何既有公共 API 的签名或语义（只 additive 新增），未改 go.mod /
go.sum。
验证：GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；
真 PostgreSQL（postgres:16-alpine @55432）下 GAK_PGREF_DSN=... go test
./pgstore/ -count=1 -v 全绿。

### 新增(runtime)：Workflow 面高层 Facade——安全默认装配蒸馏为最小接入面（#182）

* feat(runtime): Workflow 面高层 Facade——安全默认装配蒸馏为最小接入面（runtime#182）
runtime 包定位写明「Loop/Workflow/存储/事件 的接线与默认口径」，此前只有
Loop 面兑现。本文件补 Workflow 一等面：
- NewWorkflow(WorkflowConfig{Backend, ...})：存储三形态（内存缺省 /
  SQLite / PG）同一构造面同一 API；PG/SQLite 事件随快照单事务落库
  （Joint，孤儿事件/终态事件丢失的崩溃窗口结构闭合）；未知形态类别
  装配期拒绝（不静默回落内存）
- Bind(graph) → WorkflowApp：Run/Resume/ReturnTo/RunAsync 签名与 Engine
  一致；**执行所有权串行化默认开**（#172 的 RunOwner，进程内闸 TTL 5m，
  拿不到所有权 ErrRunTaken）——跨进程形态显式注入 RunGate
  （BoardRunGate 独用板），显式关 OwnershipDisabled；三态在 Report()
  可查（默认开 / 显式关 / 宿主闸，不静默缺失）
- 事件读面恒有（Bus() Subscribe），观测回调 Observer 可选挂
- kernel 判据穿透：Engine()/Store()/Rerun 直通；不做万能 Config——
  提示词/工具/模型仍全由宿主注入；多副本走 cluster 包不重复装配
验收（对照 issue §4）：
- 一个构造函数跑通「定义图 → 执行 → 挂起 → 审批恢复 → 观测读面」全程
  （README 最小接入示例 14 行；测试全程 40 行；三存储形态同一套用例，
  PG 无 DSN 显式 skip 写明起法）
- 同 runID 并发入口默认被串行化（并发用例；ErrRunTaken 可判）
- 现有构造面零回归（Loop 面零改动；runtime 全量 + PG 形态用例绿）
- api-lifecycle：runtime 包 additive（Experimental 不变）
* fix(runtime): workflow.go 包注释去重定级标记（一包恰好一处，runtime#182 门禁）

### 新增(runtime)：Workflow 面高层 Facade——安全默认装配蒸馏为最小接入面（runtime#182）

runtime 包定位写明「Loop/Workflow/存储/事件 的接线与默认口径」，此前只有
Loop 面兑现。本文件补 Workflow 一等面：
- NewWorkflow(WorkflowConfig{Backend, ...})：存储三形态（内存缺省 /
  SQLite / PG）同一构造面同一 API；PG/SQLite 事件随快照单事务落库
  （Joint，孤儿事件/终态事件丢失的崩溃窗口结构闭合）；未知形态类别
  装配期拒绝（不静默回落内存）
- Bind(graph) → WorkflowApp：Run/Resume/ReturnTo/RunAsync 签名与 Engine
  一致；**执行所有权串行化默认开**（#172 的 RunOwner，进程内闸 TTL 5m，
  拿不到所有权 ErrRunTaken）——跨进程形态显式注入 RunGate
  （BoardRunGate 独用板），显式关 OwnershipDisabled；三态在 Report()
  可查（默认开 / 显式关 / 宿主闸，不静默缺失）
- 事件读面恒有（Bus() Subscribe），观测回调 Observer 可选挂
- kernel 判据穿透：Engine()/Store()/Rerun 直通；不做万能 Config——
  提示词/工具/模型仍全由宿主注入；多副本走 cluster 包不重复装配
验收（对照 issue §4）：
- 一个构造函数跑通「定义图 → 执行 → 挂起 → 审批恢复 → 观测读面」全程
  （README 最小接入示例 14 行；测试全程 40 行；三存储形态同一套用例，
  PG 无 DSN 显式 skip 写明起法）
- 同 runID 并发入口默认被串行化（并发用例；ErrRunTaken 可判）
- 现有构造面零回归（Loop 面零改动；runtime 全量 + PG 形态用例绿）
- api-lifecycle：runtime 包 additive（Experimental 不变）

### 新增(pgstore,cluster)：ReadyBoard.ClaimReady 就绪索引单查询原子认领（#173）

* feat(pgstore,cluster): ReadyBoard.ClaimReady 就绪索引单查询原子认领（runtime#173）
pgstore（README「O(n) List 根治」排期的兑现）：
- BoardStore 实现 taskboard.ReadyBoard.ClaimReady：一条 SQL 完成「筛就绪
  候选 + FOR UPDATE SKIP LOCKED 行锁 + 令牌/代次铸造 + 状态翻转」，判定与
  提交同一事务（无判定—提交窗口）
- 就绪判据逐条对齐 kernel ready.go 契约：open/failed + 过期 claimed（接管
  语义）+ 依赖全 done（NOT EXISTS 翻译，缺失=未完成）+ 词表外状态不进候选；
  状态白名单与 kernel 词表的对齐由测试逐态钉住（AllStates 出口驱动）
- 调度维度 additive：SubmitScheduled（priority DESC 先出队 / not_before
  未到不领）——零值 = 旧行为逐字不变；单条 Claim 不读这两列
- schema 迁移：两列幂等补列 + 两个部分索引（open/failed 就绪集；claimed
  到期时刻接管扫描）；空转副本批量领取沿索引走，不再全表扫
cluster（可选启用，零值=零回归）：
- Config.ReadyBatch > 0 时 worker 认领改走批量领取；宿主过滤（挂起等审批/
  暂停/能力匹配）在认领后跑，落选认领当场归还（归还失败走观测出口可见）
- 与 ReconcileTakeover 互斥（对账闸要求认领前问宿主），装配期 fail-fast；
  phase 词表新增 release
验收（真 PG，无 DSN 显式 skip）：
- 契约基本面 / 状态白名单逐态 / 依赖 / 调度序 / 双副本并发单赢家 /
  过期接管+迟到 Complete/Renew 拒收 / EXPLAIN 无 Seq Scan（2 万行表）
- cluster ReadyBatch 端到端 + 挂起会话不空转重领 + 落选归还断言
- 基准（1 万行表、M6 本机）：ClaimReady ≈4.9ms/拍 vs List ≈14.9ms/拍
  （后者随任务量线性放大，前者恒定）
- 变异反向验证：白名单放开 done → 红；去掉依赖判据 → 红；批量落选不归还
  → 红；恢复各绿
* docs(semantics): 共享语义矩阵锚点随 #172/#173 装配面重定位
#173 的 claimNextBatch / batchCandidateRunnable 插入使 cluster/worker.go
369 行之后整体 +71；Config.ReadyBatch 与装配校验使 cluster/cluster.go
631 行之后整体 +14。语义本体未动，只重锚：worker.go 369→440 / 410→481 /
427→498 / 518→589 / 528→599 / 532→603 / 536→607；cluster.go 631→645 /
632→646 / 668→682 / 735→749。散文表与机器登记段同步改（两处漂移即红）。

### 新增(workflow)：同一 runID 控制面操作的所有权装配 RunOwner（#172）

* feat(workflow): 同一 runID 控制面操作的所有权装配 RunOwner（安全默认串行化，runtime#172）
判据单源：租约判定全部落在 kernel taskboard.Board（认领原子、令牌由存储
铸造、过期接管、迟到释放凭 ErrLeaseLost 拒收），本包不写第二份：
- RunGate 接缝 + 两个构造子：BoardRunGate（宿主任意 Board）与
  MemoryRunGate（kernel coord BoardAdapter + MemoryBackend——判定逻辑与
  跨进程形态同一份）
- RunOwner 包装 Engine 三入口（Run/Resume/ReturnTo/RunAsync），签名一致：
  入口前认领、收场释放（ctx 解绑——取消也要还租约）、ErrRunTaken 可判
  原因（等待语义可配 Wait/Poll）、TTL 必须为正（零值=不限期=崩溃后
  永久占用，装配期 fail fast）
- 边界写死：闸任务板必须独用（cluster 认领路径会抢走一切可领任务）；
  闸任务登记按 Submit（open 幂等）→ Seed 兜底探测，都不支持时如实报错
测试（含变异反向验证：旁路租约层必红）：
- 并发双入口单赢家 / Resume-ReturnTo 竞争；等待模式归还后成功、超时拒
- 过期接管（memory+sqlite 假时钟确定性触发；PG 库端时钟真实判定）+
  迟到释放 ErrLeaseLost + 不动摇接管者
- 三形态（memory/sqlite/pg）同一套竞争判据；释放存储故障经
  OnReleaseError 可见不静默吞
- doc.go 宿主义务段改指安全默认装配（绕过装配仍须自证）
* chore(site): gen:reference 重生成（workflow 包面随 #172 扩张；依赖地板随 main 同步）

### 新增(runtime)：下游收编第一批——上游新增原语接线（部分，分支进行中）

- workflow: 失败处置判据单源 sop.DecideFailure（重试触发判据留执行器，分歧 godoc 记录）
- cluster: 两份 CloseGraceful 排空收敛段合并 awaitGracefulDrain（仓内单源）
- cluster: cleanupContext 收编 async.DetachedWithTimeout
- cluster: workerErrorSink 收编 ratelimit.Realert（机制面删除，测试假时钟迁移 clocktest）
- externalharness: TruncateTail 委托 stringx.TruncTailBytes
- artifactstore: localfs/s3 三处 tee 摘要收编 encoding.Sha256Tee
- pgstore/sqliteadapter: mintToken 委托 taskboard.MintLeaseToken

- 杂务(site)：gen:reference 重生成（rebase 到 #179/#194 后的依赖面投影）
- 杂务(deps)：新增 oagentkit/tools v0.18.0（codexparse 单源件的地板面）
- 杂务(site)：重生成 releases.md 与 llms.txt——v0.17.0 版本段入版本表

CI 的「生成页同步校验」判红：site/src/reference/releases.md 的版本表缺 v0.17.0 段
（CHANGELOG 已补该段，生成器据此刷新），llms.txt 的事实快照同步更新。
自证：node site/scripts/gen_reference_pages.mjs --check ⇒ OK：25 个生成产物与仓库事实同步。
Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>

- 杂务(site)：合并 main 后重生成 reference 页与 llms.txt

解决与 origin/main 的合并冲突（生成物 site/src/.vuepress/public/llms.txt），并按生成器
重生成全部产物 —— 生成器是唯一事实源，冲突不以手工挑版本的方式解决。
自证：node site/scripts/gen_reference_pages.mjs --check ⇒ OK：25 个生成产物与仓库事实同步。
Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>

- 杂务(site)：重生成 reference 页与 llms.txt——包行数随 #174 矩阵用例同步

CI 的「生成页同步校验」判红（生成物与仓库事实不同步），本提交按生成器重生成：
- site/src/reference/packages.md 与 site/src/.vuepress/public/llms.txt 的包行数随
  #174 六维度矩阵用例新增的生产文件同步。
自证：node site/scripts/gen_reference_pages.mjs --check ⇒ OK：25 个生成产物与仓库事实同步。
Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>

- 杂务(site)：重生成 reference 页与 llms.txt——包行数随 #173/#181 实现同步

CI 的「生成页同步校验」判红（生成物与仓库事实不同步），本提交按生成器重生成：
- site/src/reference/packages.md：artifactstore 140→423 行、artifactstore/localfs 421→543 行、
  pgstore 4546→5697 行（#173 的 ClaimReady 实现与 #181 的归档面新增生产文件）；
- site/src/.vuepress/public/llms.txt：生产代码 31553→33109 行 / 150→152 个文件。
自证：node site/scripts/gen_reference_pages.mjs --check ⇒ OK：25 个生成产物与仓库事实同步。
Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>

- 杂务(deps)：sqlite v1.64.0 + x/time v0.16.0 地板（govulncheck 绿）

- modernc.org/sqlite v1.61.0 → v1.64.0（间接 libc v1.79.0 → v1.80.1）
- golang.org/x/time v0.14.0 → v0.16.0
- 其余矩阵依赖已在最新：kernel v0.92.0 / pkg v0.76.0 / concurrency v0.45.0 /
  workflow v0.11.6 / agent v0.17.1 / guardx v0.31.0 / pgx v5.13.0
- govulncheck：No vulnerabilities found；make check（vet/test/deps）全绿
* chore(site): gen:reference 重生成（依赖地板随 sqlite/x-time 抬升）

- 杂务(site)：gen:reference 重生成（rebase 后折叠 v0.16.0 站点变更与 kernelFloor v0.92.0）
- 杂务(deps)：kernel v0.92.0 地板 + 站点 kernelFloor 同步（三仓发版收口）

- kernel v0.92.0（#652-#655 四 additive 导出）+ pkg v0.76.0 + concurrency v0.45.0
- site/data/pitfalls.json kernelFloor 对账 v0.92.0 + gen:reference 重生成
- GOWORK=off 三模块全绿；五条 check-*.sh 门禁全过

- 杂务(deps)：pkg v0.76.0 + concurrency v0.45.0 地板（kernel v0.92.0 随 tag 跟进）

- 文档(semantics)：S3b 锚点修正——#179 重定位落在了空行 749，同语义真位置 767
- 文档(semantics)：共享语义矩阵两锚点随 CloseGraceful 单源化重定位（S3b 排空回落 cancel→735 / S6 ResultEventType→137，门禁恢复逐条可核）

- pgstore/sqliteadapter: 事件归一与租户裁决收编 kernel 本尊

- normalizeEvent/stepIDArg → eventbus.Normalize/StepIDArg（kernel#653，落库口径单源）
- resolveTenant → tenant.Resolve（kernel#654，三段判定单源）
- 双 ErrTenantMismatch 哨兵改 kernel 哨兵别名（errors.Is 跨适配器同一结论）

- internal/ident: CheckKVEntry 判据随 envx 收编删除（判据契约测试单源在 envx 包）
- workspace/profile/container: env 清单纪律收编 envx（#722）；externalharness/containerbackend: 微助手三件收编（#724）

- workspace validateEnv/mergeEnv → envx.ValidateKVList/MergeKVNoOverride（哨兵映射回本包）
- profile resolveCredentials → envx.MergeKVNoOverride 累积合并
- container runner resolveEnv → envx.ResolveWhitelist
- appendOnce/firstLine/aliveCtx → slicex.AppendIfAbsent/stringx.FirstLine/contextx.Alive 薄委托

- trace/externalharness: 数值归一与 map 取值家族收编 convert（AnyToInt64OK + MapGet 家族，oekit/pkg#721）

- 测试(externalharness)：六维度真实执行验收矩阵——可离线执行格落码 + 矩阵成表（runtime#174）

可离线执行格（真进程、真进程组，任何机器必跑）：
- TestMatrixCancelGenericCLIPGroup 取消维度：长睡脚本 → 执行中 Cancel ⇒
  生命周期 cancelled + 完整性 partial + 显式缺失面 + **进程组收口可见**
  （脚本派生的 sleep 子进程必须退出，不留孤儿）
- TestMatrixStreamingParseJSONL 流式解析面：真 codex 事件形状的半坏 JSONL
  ⇒ partial + 坏行可见（不许冒充完整成功）
凭证环境格（GAK_CODEX_REAL=1 门，未装/未配凭证显式 skip 写明起法）：
- TestCodexRealExec 执行（真模型结构化任务三轴）
- TestCodexRealCancel 取消（真进程组收口）
- TestCodexRealResume 续跑（ExternalSession 会话贯通；未回带会话如实 skip）
矩阵成表（docs/EXTERNAL-HARNESS.md §5）：六维度 × 四执行体逐格 = 用例名
或 ⛔ + 阻塞理由；Claude Code / OpenCode 维持 ⛔（协议未验证不写适配器，
阻塞纪律不放松）；流式格的 ⛔ 是**分立声明**不是缺口——Executor 契约是
收口的结构化结果，实时增量归 cluster DeltaSink 面。
本机实测：codex 0.174.0 健康探测真跑通过；无凭证环境跳过真实模型调用格。

- 测试(workflow)：Workspace / Artifact / 控制面闸联合故障矩阵（runtime#175）

三者的单点故障各有用例；本文件钉**组合**：长任务的现实故障恰恰是叠加的。
矩阵四格（每格真 PG + 内存对照）：
- 格 1 Gate 恢复 × workspace Reattach 竞争耗尽：决策不落库、挂起保持
  （令牌不变）、清障后同一令牌重试成功；故障期间无终局事件（不静默）
- 格 2 控制面 RerunFrom × 产物记录读失败：fail-closed 拒绝重跑、节点零执行、
  已接受指令留痕原样保留（留痕 ≠ 执行），闸不误开
- 格 3 Rerun × 控制指令陈旧：期望代次落后 ⇒ rejected_stale 留痕；赢家指令
  照常驱动重跑，且产物失效判定不旁路（无记录 = fail-closed 进重开集——
  a 不在指令集里却因失效判定重跑，旁路判定即红）
- 格 4 三者同拍叠加：每个故障分别可见、快照纹丝不动、无终局事件、
  goroutine 不泄漏；全部清障后同一挂起一路走通
每格断言「终态 + 事件 + 可续跑」三件套。变异反向验证（2 条全打红）：
- Rerun 旁路 Stale fail-closed（stale, _ :=）→ 格 2/4 红
- 决策无视 Reattach 失败（_ = Reattach）→ 格 1/4 红
恢复后全量 workflow 套件绿。


- trace：终态判定与状态映射收编 delegate 本尊（Terminal/ToContractStatus，kernel#652）

## [v0.16.0] — 2026-12-09

### 新增(workflow)：滚动升级兼容矩阵成文 + 矩阵门禁入 CI

按 issue #177 §4 的五条验收标准落地：
1. 升级矩阵成文：新增 docs/UPGRADE-MATRIX.md（行 = 升级场景，列 =
   Run / Resume / ReturnTo / Approve / 事件消费；每格 = 预期行为 + 真实
   用例指针，没有判据的格显式写「未支持」，不留空）。
2. 端到端滚动升级用例：workflow/upgrade_test.go（内存形态 6 个用例：旧
   版本写入快照与事件 → 新代码接手续跑与恢复；版本身份升级显式拒绝；同名
   版本内容变化显式拒绝）+ workflow/upgrade_pg_test.go（PG 形态，按
   GAK_PGREF_DSN 惯例，无库时显式 skip 不伪造结果）。
3. 挂起中换版：旧版本实例按原版本恢复、新版本实例走新版本、两者互不串
   （TestUpgradePendingGateOldVersionResumesOldRun /
   TestUpgradePendingGateReturnToRejectedByNewVersion）。
4. 协议解析失败降级：Codex JSONL 有坏行 ⇒ partial + 显式缺失项；解析失败
   合成的结果同样不报 full（externalharness 两处最小生产改动 + 用例断言）。
5. 兼容纪律清单：快照格式 / 事件形状 / 存储表结构三类面，逐条写明哪些
   格式变更会显式拒绝、哪些会静默错（禁止）。
另：仓内门禁 scripts/check-upgrade-matrix.sh（抽矩阵 → 逐格查指针 → 核
指针指向的测试函数真实存在，缺一即红）接入 .github/workflows/ci.yml 的
test 作业；PG 形态用例接入 integration 作业；站点生成页同步重生成。

### 新增(runtime)：共享语义跨执行面对照矩阵 + 机核门禁（issue #176）

把 README 的「共享的是 Run / Step / Checkpoint / Event / Cancellation 语义与读面」
从声明落成**逐项可判**的对照表，并给每项配跨执行面对账用例。
新增：
- docs/SHARED-SEMANTICS.md：12 项共享语义矩阵（7 一致 / 5 分立），每项带
  workflow 侧与 cluster 侧 file:line 证据、一致性断言用例名与判定；分立项
  逐条写明边界（执行身份取源 / 中断读面与事件面 / 会话级显式取消 /
  事件类型词表 / 产物失效）。
- cluster/shared_semantics_test.go：内存形态跨面对账用例 10 条（Run 身份、
  Checkpoint 恢复、取消、挂起与审批、陈旧拒绝、事件读面、终态口径，以及
  4 条分立边界的钉桩）。
- cluster/shared_semantics_pg_test.go：真 PG 形态跨面对账用例 2 条（挂起与
  陈旧决策、并发决策单赢家）——落在 cluster 包下，CI 的 integration 作业
  真会跑到。
- scripts/check-shared-semantics.sh：机核门禁，逐条核对登记的 file:line
  真实存在、用例名真实存在、一致项必有对账用例、分立项必写裁决要点、
  PG 形态的运行包真被 CI integration 作业跑到、一致项数量 >= 5。
修改：
- .github/workflows/ci.yml：test 作业接入共享语义对照门禁。
- README.md：追加一行对照矩阵指针（不重排既有段落）。
- site/src/reference/gates.md：站点生成页随 ci.yml 同步（生成物纪律）。
真不一致的裁决：5 项分立（不改公共 API 签名、不动生产代码行为）：
- S1b 执行身份：workflow 复用调用方给的稳定 runID；cluster 每次执行新铸
  runID（Trace 的 Session→Run 两级锚点）——会话身份仍共享。
- S3b 中断读面/事件面：workflow 读面 interrupted 且不出终态事件；cluster
  读面 failed 且出 agent.session_status{failed}（快照仍不落终态）。
- S3c 会话级显式取消：控制面 cancel 只有 cluster 面有并落 cancelled 终态；
  workflow 无控制面接缝。
- S6b 事件类型词表：workflow_* 对 agent.*（ADR-0011 既定分立）。
- S7 产物失效：只有 workflow 面有 Stale 读面（投影 kernel sop.Invalidate）；
  cluster 执行引擎装配面无产物接缝。
零回归：既有 workflow/pg_test.go 与 cluster/pg_cluster_failure_test.go 未改动。
本地校验全绿：go vet / build / go test ./... / 六个样例 go run / 六个门禁
脚本 / scripts/run-pg-integration.sh（真 PG 跑通 pgstore + cluster）/
api-lifecycle 定级门禁（matrix-tools @ c4da65c）/ 站点生成页同步 + 链接门禁
+ 站点构建 / go test -race ./cluster/ ./workflow/。

### 重构(cluster)：execEnv 装配双份收敛为单源 newExecEnv

Cluster.New 与 NewRemoteExecutor 各持一份逐字段的 execEnv 字面量装配
（15 个字段 × 2，含 takeoverGate 钩子转换与 finisher/workerErrors 接线）
——新增执行面字段要改两处，漏一处即静默漂移（与 loopSpec 同一条
「装配点只写一份」纪律的补全）。
改法：worker.go 新增 execEnvOpts（入参面）+ newExecEnv（单源装配，
finisher 与 store 同源、reconcileTakeover 统一收成布尔闸），两个装配
点改为传 execEnvOpts。公开 Config/RemoteConfig 字段布局零变化。
* chore(repo): .gitignore 忽略 .v2c 会话产物；站点投影随 cluster 行数追平
rebase 到 kernel v0.90.0 地板（#169）之后，CHANGELOG v0.15.0 缺行已由
main 侧补齐，本提交只剩：.v2c/ 会话产物忽略 + packages/llms 投影随本分支
cluster 包新增 execEnvOpts/newExecEnv 的行数变化追平。

- 构建：kernel 地板追平 v0.90.0（含 CHANGELOG v0.15.0 缺行补齐与站点页同步）

- 杂务(config)：迁移收尾——去矩阵框架措辞，站点地址 oagentkit.github.io → yi-nology.github.io

goagent-kernel / goagent-runtime 已从 oagentkit 模块矩阵注销（matrix-tools#325），
两仓只归属 yi-nology org。本单清偿迁移遗留配置：
- AGENTS.md / README：去「矩阵分层 tier 5 / 矩阵内仓」框架措辞，保留装配层定位
  与上游依赖事实（agent/guardx 在 oagentkit、goagent-kernel 在 yi-nology）。
- 站点地址死链修正：oagentkit.github.io/goagent-runtime/ 实测 404（Pages API 确认
  真地址为 yi-nology.github.io/goagent-runtime/）——README 站点链接、site README
  llms 徽标、生成器 site 常量与 goagent-kernel llms 链接一并换真域名；
  指向 oagentkit 家族站的链接（仍真实存在）保留。
验证：gen_reference_pages --selftest 17/17、--check 25 产物同步、check-links 42 页
全绿；全仓 grep oagentkit.github.io/goagent 零残留。


- 文档(changelog)：预写 v0.16.0 待发版段（共享语义对照矩阵 #176 + 滚动升级兼容矩阵 #177）

issue #176（PR #184）与 #177（PR #185）已合入 main，本 PR 补版本节并同步
生成物。
改动：
- CHANGELOG.md：**只增** v0.16.0 段（旧版本段一字未动，手写发布说明保留）；
- site/src/reference/releases.md + site/src/.vuepress/public/llms.txt：
  由 site/scripts/gen_reference_pages.mjs 按仓内事实重生成（--check 已绿）。
验证：gen_reference_pages.mjs --check OK（25 个生成产物同步）；CHANGELOG 覆盖级
判据由 CI changelog 作业复核（gen_changelogs.py --check，两级覆盖口径）。


## [v0.15.0] — 2026-12-09

### 新增(runtime)：升级 oekit/oagentkit/kernel v0.89.0 并深度演进结构与红利收编

* fix(runtime): 升级 oekit/oagentkit/kernel 至最新并对齐租约/契约/产物失效逻辑
1. 依赖升级（主模块 + bridge + artifactstore/s3）：
   - github.com/oekit/pkg -> v0.74.1，concurrency -> v0.44.1，logx -> v0.15.0
   - github.com/oagentkit/llm -> v0.27.1，textx -> v0.14.1
   - github.com/yi-nology/goagent-kernel -> v0.88.0
2. 升级对应的逻辑修复与契约对齐：
   - cluster：Config/RemoteConfig 新增 LeaseRenewTimeout（装配期拒负，透传
     kernel worker.LeaseSessionConfig.RenewTimeout）；lease.Close 与任务
     Release 改用脱离父 ctx 取消且带明确上界的收场上下文（对齐 kernel v0.87.0 #614）
   - pgstore：MachineStore 接入 kernel v0.86.0 runner/runnertest 共享契约套件，
     并在 AGENTS.md 与 ADR-0020 判据套件面同步登记 runner/runnertest
   - workflow：补充 kernel v0.87.0 sop.Invalidate 部分记录漏记前驱 fail-closed 用例
3. 同步 site/data/pitfalls.json（kernelFloor -> v0.88.0）并重生成站点产物。
* feat(runtime): 升级 kernel v0.89.0 并深度采用 oekit/oagentkit 红利与结构治理
1. 依赖升级（主模块 + bridge + artifactstore/s3）：
   - github.com/yi-nology/goagent-kernel v0.88.0 -> v0.89.0（pitfalls.json kernelFloor 同步）
2. 吃进 oekit / oagentkit / kernel v0.89.0 红利（零新增外部模块边）：
   - oekit/concurrency/loop：cluster/quota.go RunQuotaSweeper（IntervalAfterCompletion + 单轮 panic 存活）与 cluster/machine.go heartbeatLoop 接入 loop.Run
   - oekit/concurrency/retry：cluster WaitSince -> retry.Poll、sleepCtx -> retry.Wait、localfs resolveExistingWrite -> retry.DoValue、control/workspace 8 处 CAS 重试 -> retry.Do/DoValue
   - oekit/concurrency/async：全仓生产后台协程升级为 async.GoSafeLabeled（17 处），收场脱钩统一为 async.DetachedContext
   - oekit/pkg/stringx：5 处手写 crypto/rand->hex 收编 RandomToken/OrFallback，删手写 itoa；externalharness TruncateHead 委托 stringx.TruncBytes
   - oekit/pkg/encoding & errors：5 处非流式 sha256+hex 收编 encoding.Sha256Hex；pgstore/sqliteadapter appendControlAudit 升级 errors.Recovered + errors.Append；adjudicate 改用 errors.Append 全量聚合失败
   - oagentkit/guardx/logredact：新增 observe.RedactSink 观测面凭据脱敏包装器（深拷贝 Payload，不改写原事件）
3. 仓内结构治理与去重（零导出 API 破坏）：
   - agentloop/loop.go（1161 -> 710 行）拆出 control_loop.go / history.go / events.go，三处工具施加段收编为单源 executeCall + recordToolOutcome，删死代码 unansweredCalls
   - workflow/engine.go（1007 -> 590 行）拆出 gate.go，Resume/ReturnTo 前置校验收编为单源 loadAwaitingDecision
   - 新增内部单源包 internal/eventutil（BusEmitter）与 internal/ident（CheckName/FirstNonEmpty/CheckKVEntry），已登记 api-lifecycle.yaml（since v0.15.0）
   - trace：三份重复数值提取器收编为 anyToInt64 单源；新增 Collector.Reset(sessionID) 内存治理读面
   - containerbackend：合并单源 stableResourceName 与 pollSleep（消除循环内 time.After 泄漏），清理 4 处过时 make architecture-check 注释漂移

- 文档(changelog)：预写 v0.15.0 待发版段（依赖升至最新 + oekit/oagentkit 红利收编 + 结构治理）

* docs(changelog): 预写 v0.15.0 待发版段（生成器口径，含本 PR 自身提交的渲染条目）


## [v0.14.4] — 2026-12-08

### 修复(agents)：kernel 契约面清单随包面扩张修订 + 双向对账门禁（#137）

现状：AGENTS.md 边界纪律第 4 条把 pgstore/ 与 sqliteadapter/ 对 kernel 的
import 钉成 8 包清单；kernel 包面扩张后，pgstore 生产代码已 import
scheduling（租约判定面 TaskLeaseOracle）与 runner（选择判据本体
Select/Match/SelectFair），测试面另涉 artifact/backend/delegate/
invocationtest/boardtest ⇒ 字面违规、精神合规（消费判据本体，不是另写一套）。
改法（采纳 issue #137 的「修订清单」路线）：
- AGENTS.md：契约面定义为**封闭集合**，分「契约面（生产代码）」与
  「判据套件面（测试代码额外允许）」两张表，随 kernel 包面扩张修订；
- 新增 ADR-0020（口径与取舍推导），docs/adr/README.md 索引加行，
  README「判据的归属」段留摘要 + 链接；
- 新增 scripts/check-kernel-import-faces.sh：清单从 AGENTS.md 解析，与实际
  import 面**双向**对账——越界红、清单里有而实际没人用也红；接进 CI test 作业。
不采纳「移边」方案（把 runner/scheduling 的消费挪到消费侧）的理由见 ADR-0020：
要动 ADR-0019 已采纳的接线形态，且与「参考实现 = 判据原样落库」的定位相悖。
验证：
- 门禁先红后绿：把 AGENTS.md 的清单换回改动前的 8 包 ⇒ EXIT=1，红项为
  「生产面越界 runner / scheduling」「契约面清单过时 sidetest」「测试面越界
  artifact / backend / delegate / invocation/invocationtest / sidetest /
  taskboard/boardtest」；改成新清单后判绿；
- 变异验证：契约面删掉 runner ⇒ 判红（越界）；契约面加一个没人用的包 ⇒
  判红（清单过时）；还原后判绿；
- go build/vet/test 全绿；站点生成物已重生成，gen_reference_pages.mjs --check 通过；
  site/scripts/check-links.mjs 通过。
Fix: AGENTS.md's kernel import allow-list for pgstore/sqliteadapter lagged
behind kernel's package growth (production code already imports scheduling
and runner). Revise the list into two closed sets, record the reasoning in
ADR-0020, and add a machine gate that reconciles the declared list against
the actual import surface in both directions.
Closes #137

### 修复(pgstore)：指路接回真实入口 + 落一条机械门禁（#136）

现状：pgstore/README.md 与 pgstore/cluster 用例的 skip 信息指着 5 个本仓
**不存在**的入口（make integration / examples/docker-compose.yml /
examples/pgstore / cmd/pgsmoke / CI 的 integration-pg 作业）⇒ PG 契约的本地
复跑路径不可达；examples/reference-runtime/README.md 还有两处坏相对链接。
改法：
- Makefile 补 integration 目标 + scripts/run-pg-integration.sh：把 CI 的
  integration 作业（postgres service container + 两步 go test）搬成本地形态
  （起库 → 真跑 → 拆库），缺 docker 明确报错退出；
- pgstore/README.md / doc.go / pg_test.go / cluster/pg_cluster_test.go 的
  指路全部改指真实入口；
- examples/reference-runtime/README.md 两处链接修成 ../../pgstore/README.md；
- 新增 scripts/check-doc-paths.sh（文档指路门禁）+ scripts/doc-path-exempt.txt
  （仓外引用免判清单），接进 CI test 作业，防「指路又指空」。
验证：
- 门禁在改动前判红（EXIT=1，命中全部 5 个幽灵入口 + 2 处坏链接），改动后判绿；
- 变异验证：写回幽灵入口 / 加坏链接 / 删 Makefile 目标 ⇒ 门禁分别判红；
- make integration 实跑：起 postgres:16-alpine → pgstore 15.1s ok、
  cluster 17.4s ok → 拆库，EXIT=0；
- go build ./... && go vet ./... 全绿；go test ./... -count=1 全绿；
- 站点生成物已重生成（gen_reference_pages.mjs --check 通过）。
Fix: pgstore docs and skip messages pointed at 5 non-existent entrypoints
(make integration / examples/docker-compose.yml / examples/pgstore /
cmd/pgsmoke / the integration-pg CI job), leaving the local PG contract
re-run path unreachable. Restore it (make integration), repoint every
pointer at a real entrypoint, and add a machine gate
(scripts/check-doc-paths.sh, wired into the CI test job) so it cannot rot
again.
Closes #136

- CI：.PHONY 补全 + 尾换行 + api-lifecycle 判据接到本仓 push（#139）

现状（三处独立）：
1) Makefile 的 .PHONY 只声明了 check test vet build demo deps race artifact-s3-e2e
   integration，漏 k8s-e2e 与 osb-e2e ⇒ 目标与同名文件/目录并存时 make 会
   「以为目标是最新的」而跳过执行（判据入口静默不跑 = 看起来绿其实没跑）；
2) control/rerunfrom_test.go 缺文件尾换行（全仓唯一一个）；
3) api-lifecycle.yaml 写着「新增生产包 ⇒ 同步登记 + 包注释打标记（双向判据，
   缺一即红）」，但执行面（matrix-tools/scripts/verify_api_lifecycle.py）此前
   只挂在 matrix-tools 仓的定时作业上 ⇒ 本仓 push 时漏登记不会红，最长滞后
   约一天。
改法：
- .PHONY 补 k8s-e2e / osb-e2e；
- 补 control/rerunfrom_test.go 的文件尾换行（gofmt -l control/ 现已为空）；
- ci.yml 新增 api-lifecycle 作业：clone matrix-tools 钉 c4da65c（含
  verify_api_lifecycle.py 的 SHA；changelog 作业钉的 efa5dea 还没有这个脚本），
  装 pyyaml（判据要读 api-lifecycle.yaml，缺依赖时脚本明确报「判不了不是
  没问题」⇒ 红），跑 verify_api_lifecycle.py --repo $GITHUB_WORKSPACE；
- 新增 scripts/check-repo-hygiene.sh：.PHONY ⇄ Makefile 目标集**双向**对账 +
  仓内 .go 文件逐个核尾字节，接进 CI test 作业——把「机械证明」落成仓内可跑的
  判据，而不是一次性结论。
验证：
- 仓内卫生门禁先红后绿：改动前（.PHONY 漏两项 + 缺尾换行）判红，改动后判绿；
- 变异验证：.PHONY 漏 k8s-e2e ⇒ 判红；.PHONY 声明不存在的目标 ⇒ 判红；
  新增一个缺尾换行的 .go 文件 ⇒ 判红；还原后判绿；
- api-lifecycle 判据本地真跑（与新作业同命令）✅ 红 0 / 黄 0 / 信息 0；
  变异：删掉 pgstore 的登记 ⇒ ❌「生产包未登记进 api-lifecycle.yaml」红 1，EXIT=1；
- go build/vet/test 全绿；站点生成物已重生成，gen_reference_pages.mjs --check 通过。
未做（单独裁定项，理由见 PR）：gofmt 闸不进 make vet——仓内另有 6 个 containerbackend
文件未格式化（属他人包域的在飞改动），仓级 gofmt 闸此刻必红；待该包落地格式化后
再单开一单加闸（届时需在 AGENTS.md 记下「vet/test/deps 三件套 → 四件套」）。
Fix: complete the Makefile .PHONY list, add the missing trailing newline, and
wire the family api-lifecycle judgment into this repo's own CI so a missing
package registration goes red at push time instead of at the next daily sweep.
Closes #139

- CI：actions 版本与 go-version 钉法全仓统一 + 版本卫生门禁（#138）

现状：actions 版本混用（checkout@v4×10 / @v7×1、setup-go@v5×2 / @v6×2 / @v7×1、
setup-node@v4×2 / @v5×1），go-version 三种钉法并存（精确 patch '1.27.4' / 次版本
'1.27' / go-version-file）。不红灯，但升级时容易漏作业，且三个作业可能跑在不同
patch 版本上 ⇒「CI 红本地绿」多一个变量。
改法：
- 全仓统一到各 action 的最新主版本：checkout@v7、setup-go@v7、setup-node@v7、
  upload-pages-artifact@v5、deploy-pages@v5；
- go 版本钉法统一走 go-version-file：根模块 → go.mod，嵌套模块 → bridge/go.mod、
  artifactstore/s3/go.mod（各模块 go 指令均为 1.27.4）；
- site/package.json 补 engines.node（>=22），使「setup-node 对齐 site/ 的 engines
  要求」这条可执行（workflow 的 node-version 保持 22，与现状一致）；
- 新增 scripts/check-workflow-versions.sh：机械盘点全仓 workflow 的 actions 版本与
  go-version 钉法（每种 action 只允许一个主版本 / 禁 go-version 字面量 / node 版本
  不得低于 site/ 的 engines 下限），接进 CI test 作业。
对 issue 建议切片的一处偏离（已写明理由）：issue 建议「先全量对齐到 checkout@v4 /
setup-go@v5，再单独开 PR 升级」两步走；本单直接统一到各 action 的最新主版本——
降级再升级是无收益的churn，且兄弟仓 goagent-kernel 现行口径已是 v7。
验证：
- 门禁先红后绿：改动前跑同一道门禁 EXIT=1，命中 17 处 actions 版本不统一 +
  1 处 go-version 字面量 + site/ 缺 engines；改动后判绿；
- 变异验证：单个作业把 checkout 降回 v4 ⇒ 判红；混入 go-version 字面量 ⇒ 判红；
  node-version 改 20（低于 engines 下限）⇒ 判红；还原后判绿；
- go build/vet/test 全绿（本次未改 Go 代码）；
- 站点：npm ci + npm run build 本地真跑通过（43 页），gen_reference_pages.mjs
  --check 通过；site/scripts/check-links.mjs 通过。
Fix: unify GitHub Actions versions across all workflows and pin the Go
version exclusively via go-version-file, then add a machine gate that keeps
them from drifting apart again.
Closes #138


- 文档(changelog)：预写 v0.14.4 待发版段（契约面清单 + 指路 + CI 卫生 + workflow 版本钉法）

本段覆盖自 v0.14.3 之后的 4 条修复，按生成器口径渲染（--next-version v0.14.4）：
- #137 kernel 契约面清单随包面扩张修订 + 双向对账门禁（ADR-0020 + check-kernel-import-faces.sh）
- #136 pgstore 指路接回真实入口 + 文档指路门禁（make integration + check-doc-paths.sh）
- #139 .PHONY 补全 + 尾换行 + api-lifecycle 判据接到本仓 push（check-repo-hygiene.sh）
- #138 actions 版本与 go-version 钉法全仓统一 + 版本卫生门禁（check-workflow-versions.sh）
本提交只改 CHANGELOG.md 与站点投影生成物（site/src/.vuepress/public/llms.txt、
site/src/reference/releases.md），不改任何生产代码；历史段的手写发布说明原样保留
（纯增量）。


## [v0.14.3] — 2026-12-08

### 修复(workflow)：runState 的并发声明与实现对齐——锁外只走锁保护读面（#128）

workflow/state.go 声明「全部字段由 mu 保护」，但 engine.go 多处**无锁**读写
runState 字段：Resume 读 status/pendingToken/pendingNode/pendingTarget、
ReturnTo 读同一组、resumeGate 读 pendingNode/pendingTry/pendingDigest、
resumeSub/returnToSub 读 pending 锚点、applySubResult 读 pendingTry/
pendingTarget、Run 读 status/input/pending 锚点。当前实害＝否（每个入口
loadState 新建 st，同 runID 并发由文档约束宿主串行化），但一旦宿主绕过串行化
（Resume 与 Run 并发是直觉上容易写的形态）或未来有人在 execute 窗口外并发
调用这些路径，就是真数据竞态，且 -race 只有并发真发生才报、门禁不拦。
issue #128。
改动（走 issue 建议切片 ①：逐点补 st.mu，锁窗口只盖字段访问、不盖执行）：
- workflow/state.go：
  - 并发声明改成**可实现**的形态：全部**可变**字段由 mu 保护，锁外只走本文件
    的锁保护读面；runID 是身份锚点（构造后不再变、不参与并发写），可无锁读；
  - 新增锁保护读面：pendingAnchor（挂起锚点的一次性快照：状态/令牌/节点/子
    流程目标必须看到**同一时刻**的一致组合——逐字段各读一次会拼出「一半新
    一半旧」的锚点，假令牌会让 fail-closed 的决策闸放行陈旧决策）、pending()、
    statusValue()、inputValue()、statusView()；
  - snapshotForPlan 改为自持锁（它读 Done/Status 两个可变字段）；buildFields
    补「调用方须持锁」声明。
- workflow/engine.go：Status / Run / Resume / ReturnTo / resumeGate /
  resumeSub / returnToSub / applySubResult / Reopen 的锁外直读全部改走锁保护
  读面（锁窗口只盖字段访问，节点执行体仍不持锁调用）。
- workflow/doc.go 与 api-lifecycle.yaml：落「同一 runID 的并发入口（Run /
  Resume / ReturnTo）须由宿主串行化」——状态**字段**的访问由 mu 保护，但**跨
  入口的逻辑串行化**不是锁能兜的（cluster 的任务板认领就是这一层）。
- 新增 workflow/state_race_test.go：把「声明」变成机器可判的东西。
验证：
- 新增两条用例：TestRunStateConcurrentAccessIsRaceFree（同一份 runState 的
  写面（commit）与读面（snapshotForPlan / pending / statusValue / inputValue /
  statusView）并发，-race 必须全绿）、TestConcurrentResumeAndRunSameRunID
  （issue 点名的形态：同一 runID 的 Resume 与 Run 并发——不崩、不数据竞争、
  失败只可能是可判的冲突/状态漂移）；
- 反向验证（变异）：把 snapshotForPlan 改回「无锁直读字段」（修前形态）⇒
  -race 报出数据竞争，原文：「WARNING: DATA RACE / Write at 0x… by goroutine
  9: workflow.(*Engine).commit() state.go:414 / Previous read at 0x… by
  goroutine 10: workflow.(*runState).snapshotForPlan() state.go:229」；恢复后绿；
- GOWORK=off go vet ./... / go build ./... / go test ./... -count=1 全绿；
  go test -race ./workflow/ -count=1 全绿；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——
  生产代码行数变了，packages.md / llms.txt 必须同步）。
未做（issue 边界）：
- 未动 kernel checkpoint.StoreCAS 的单调判据；
- 未改「同一 runID 的并发入口须由宿主串行化」这条约束本身（保留，并落进包
  文档与 api-lifecycle 定级说明）。

### 修复(cluster)：worker 路径的静默失败给出观测出口——List/Finish 失败上报宿主回调（#127）

worker 路径上有两类失败被**静默吞掉**：任务板 List 失败（当作「无任务」继续睡）
与结果收场 Finish 失败（裸 return，任务保持可恢复等接管重跑）。两类失败都
**不产生事件**，而 Observer 只看事件面 ⇒ PG 抖动时整个集群集体空转、或某任务
跨副本无限重试，从外部**完全不可诊断**（「卡死的集群从外部不可诊断」）。
issue #127。
现状（probe）：
- cluster/worker.go claimReadyTask：`env.board.List` 失败 ⇒ `return
  taskboard.Task{}, false`，worker 当作「无任务」继续睡——PG 持续抖动时整个
  集群集体空转，零日志零信号；
- cluster/worker.go runClaimedTask 收尾：`env.store.Finish` 失败 ⇒ 裸
  return（注释说「任务保持可恢复状态，等接管重跑」）。重试判据本身对（幂等闸
  兜重复施加），但结果事件持续写失败时同一任务进入跨副本无限重试循环，无观测
  面能发现。
改动（只加观测出口，重试/接管判据不动——issue 边界）：
- 新增 cluster/workererror.go：
  - 失败阶段词表：`"list"`（任务板读面）/ `"finish"`（结果收场）——稳定
    词表，宿主可按此分流；
  - workerErrorSink：失败观测出口 + 节流器。节流口径＝**同一会话同一阶段**
    的连续失败——首次立刻上报；此后同一退避窗口（30s）内只报一次；窗口到期再
    报一次且累计次数继续累加（次数进错误文本，宿主看得见「在持续失败」）；
    成功一次即清零（下次失败重新立刻上报）。状态表有条目上限（1024），防长跑
    进程无界增长；
  - resultFinisher：结果收场面的窄接口（写结果事件 + 完成任务，同一事务）。
- Cluster.Config 与 RemoteConfig 新增 `OnWorkerError func(err error, phase
  string)`（可选；nil = 不回调）——形态与 agentloop.Config.OnEmitError 同款
  （宿主自己落日志/打点，本包不替宿主决定观测形态）。
- cluster/worker.go：
  - claimReadyTask：List 失败 ⇒ 按节流口径上报（并**保留**原纪律：仍按「无
    任务」下拍再来，不猜、不乱认领）；List 成功 ⇒ 清零计数；
  - runClaimedTask：收场走新的 finishResult——失败**上抛**（任务保持可恢复、
    等接管重跑，判据不变）+ 按节流口径上报；成功 ⇒ 清零计数；
  - execEnv：board 由具体类型 `*pgstore.BoardStore` 改为接口面
    `taskboard.RenewingBoard`（List/Claim/Release/Complete/Renew，pgstore 的
    实现本就齐备），finisher 指向同一个 pgstore.Store——没有注入点就没法在仓内
    用 fake 注入「持续失败」来证明回调被调。
验证：
- 新增 cluster/workererror_test.go（五条用例，fake board + fake finisher 注入
  持续失败）：TestWorkerListFailureIsReported（读面失败必须上报、错误文本带原
  始故障、且读不到任务板就不发起认领）、TestWorkerListFailureIsThrottled（连打
  5 拍只回调 1 次；窗口内不再回调；退避到期再报且带累计次数）、TestWorkerFinish-
  FailureIsReportedAndNotSwallowed（收场失败必须上抛且被上报；收场每次都真调
  ——不因观测而跳过）、TestWorkerErrorCountResetsAfterSuccess（成功清零后下次
  失败立刻上报、计数从 1 重新开始）、TestWorkerErrorPerSessionIsolation（不同会
  话的失败各自计数）；
- 反向验证（变异）：把 claimReadyTask 的 List 失败改回静默 `return
  taskboard.Task{}, false`、把 finishResult 的上报去掉 ⇒ 五条用例全部转红，
  报错原文：「任务板读失败必须上报：期望 1 次回调，got 0」「收场失败必须上报：
  期望 1 次回调，got 0」——正是 issue 描述的「零观测信号」症状；恢复后转绿；
- GOWORK=off go vet ./... / go build ./... / go test ./... -count=1 全绿；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——
  生产代码行数变了，packages.md / llms.txt 必须同步）。
未做（issue 边界）：
- 未动重试/接管判据（List 失败仍按「下拍再来」、收场失败仍保持任务可恢复等接
  管重跑）——本单只加观测出口，不加新失败策略；
- 未对认领面（env.board.Claim）的失败单独开口：ErrTaken 是正常竞争（不是故
  障），其余 Claim 失败极少，issue 点名的两处是 List 与 Finish。

### 修复(errors)：错误构造出口单点化——stdlib errors 与 fmt.Errorf 归口 oekit/pkg/errors（#125）

AGENTS.md 工程约定第 1 条要求「错误处理用 github.com/oekit/pkg/errors
（New/Newf/Wrap），不混 stdlib errors」，但仍有 12 个生产文件混用 stdlib
"errors" 与 fmt.Errorf。多数违规文件 import 的包名恰好叫 errors，肉眼难辨；
功能无差别，但破坏「错误构造出口单点」纪律面（oekit errors 的 code/字段面与
统计挂钩，漏网处静默降级为裸错误），且让逐文件核对变贵。issue #125。
现状（probe）：
- 生产文件（非 _test.go）import stdlib "errors" 的剩 4 个文件：
  agentiface/agentloop.go、agentiface/contract.go、
  artifactstore/artifactstoretest/artifactstoretest.go、bridge/llmchat/llmchat.go；
- fmt.Errorf 残留 37 处，分布在 12 个文件：containerbackend/mountpolicy.go 5、
  pgstore/schema.go 11、sqliteadapter/{store,exec,schema}.go 3/4/1、
  bridge/einotool/einotool.go 4、bridge/einochat/convert/convert.go 2、
  preset/preset.go 1、externalharness/{cli,codex,codex_parse}.go 2/1/1、
  agentiface/contract.go 2。
改动（只做装配层卫生；oekit errors 的判据本体不动）：
- A 组：4 个文件的 stdlib "errors" import 换成 github.com/oekit/pkg/errors
  （11 处 errors.New + 3 处 errors.Is；oekit errors 的 New/Is 与 stdlib 逐字等价）。
- B 组：37 处 fmt.Errorf 归口——17 处无 %w 的改 errors.Newf（≡ fmt.Errorf 不带
  %w）；20 处 %w 在末尾的改 errors.Wrapf(err, 格式, 其余实参)（≡
  fmt.Errorf(格式+": %w", 实参..., err)）：错误文本逐字不变，errors.Is 全链仍可辨。
- 唯一无逐字等价形态的一处：agentiface/contract.go 的
  fmt.Errorf("执行体: %w（且补终态 %s 被宿主状态机拒绝: %v）", ...)——%w 在中间，
  改 errors.Wrapf(err, "执行体（且补终态 %s 被宿主状态机拒绝: %v）", want, serr)：
  错误链（err 仍可 errors.Is/As 判）保住，文本里的「: <err>」移到末尾。全仓无第二处
  同形站点，也无用例匹配该文案。
- artifactstore/artifactstoretest 的 stdlib import 一并收口（8 处 errors.Is，
  语义等价）——issue 原文把它列为「errors.Is/As 判断用法属常规做法，不在违规面」，
  但收口后门禁不留白名单缺口。
- bridge/go.mod：github.com/oekit/pkg v0.61.5 由 indirect 升为直接依赖
  （bridge 嵌套模块现在也走 oekit errors；版本不动，API 齐备）。
防回潮（issue 建议切片 ③）：
- 新增 agentiface/error_convention_gate_test.go：整仓生产代码（go/ast 解析，
  含嵌套模块 bridge/ 与 artifactstore/s3/，白名单 examples/）不得 import stdlib
  "errors"、不得调 fmt.Errorf；判据是机械计数（残留 stdlib errors 导入数 = 0 且
  fmt.Errorf 调用数 = 0）。用例放在 #125 修复的包里——仓里没有「仓级包」，与
  cluster/goroutine_gate_test.go（issue #123）同款处置。
- scripts/check-dep-edges.sh 增加第二条判据：同样的 grep 闸（CI 的 test 作业已经
  执行该脚本），并把两项计数打进输出。
验证：
- GOWORK=off go build ./... && GOWORK=off go vet ./... 全绿（主 module + bridge
  嵌套模块）；
- GOWORK=off go test ./... -count=1 全绿（主 module + bridge）；
- bash scripts/check-dep-edges.sh ⇒「残留 stdlib errors 导入数 = 0，残留 fmt.Errorf
  调用数 = 0」；
- 反向验证（变异）：①把 artifactstore/artifactstoretest 的 import 改回 stdlib
  "errors"、把 pgstore/schema.go 的一处 errors.Newf 改回 fmt.Errorf（两处都仍能
  编译）⇒ 门禁用例转红，报错原文：「残留 stdlib errors 导入数 = 1（判据：必须 =
  0）——../artifactstore/artifactstoretest/artifactstoretest.go:25」「残留
  fmt.Errorf 调用数 = 1（判据：必须 = 0）——../pgstore/schema.go:349」；恢复后绿；
  同一变异下 scripts/check-dep-edges.sh 也判红并打出同样的计数。
- 站点生成物同步：node site/scripts/gen_reference_pages.mjs 重跑 ⇒
  site/src/reference/packages.md 与 site/src/.vuepress/public/llms.txt 随依赖面/
  行数事实更新（agentiface / artifactstoretest / bridge 三包 / preset 新增
  oekit/pkg 依赖边）；npm run check:reference 与 check:links 均绿。

### 修复(containerbackend)：会话 Exec 的调用方取消必须关流——Cancel 不再挂死到远端退出（#122）

会话式 Exec（Docker hijack 与 K8s websocket）的**调用方取消不关流**：cancel 只改
判据，不传到流 ⇒ 读侧醒不来 ⇒ Exec 挂死到**远端进程自己退出**为止。issue #122。
现状（probe）：
- containerbackend/dockersession.go：watcher 的「调用方取消」分支是空的（只有墙钟
  分支执行 stream.Close()）；且 watcher 只在 Budget.WallClock > 0 时才挂——没有
  墙钟预算时**根本没有 watcher**，取消完全无效（无限期挂死）；
- containerbackend/k8sjobsessionexec.go：同款形态（websocket 通道不随 ctx 取消
  传播 ⇒ watcher 显式关连接让读侧醒，但 Done 分支不关连接）；
- 测试掩盖：externalharness/container 的 fakeSession 在 <-ctx.Done() 立即返回，
  真实 hijack「取消不传播」的语义被替身抹掉。
影响：
- externalharness.Executor.Cancel 对容器会话后端**不成立**：默认 procxRunner 是
  「取消=杀进程组」，接缝两侧语义不对称——Executor「取消由执行器收场」的承诺对
  容器后端失约；
- 取消后 goroutine + 连接被占住到远端退出；无 WallClock 时无限期；
- 取消语义是控制面（control）的依赖：Cancel 返回成功但执行没停。
改动（判据不动：取消语义 who-decides-what 已在 kernel/procx 定型，本仓只把
「取消传到流」这最后一段接上）：
- containerbackend/dockersession.go：watcher **总是**挂（墙钟 == 0 时不设定时器、
  只听 Done）；「调用方取消」分支补上关流（stream.Close()）——**先定案再关流**的
  顺序保持不变（取消的判据已由上游 ctx 定案，这里只负责把取消传到流；重新定案会
  与 close 的竞态误判成传输故障——墙钟分支注释里的实录）；取消收场走取消判据
  （errors.Wrap(ctx.Err()) ⇒ 可判为 context.Canceled），不再落成「传输故障」或
  「终态不可判」；
- containerbackend/k8sjobsessionexec.go：同款（总是挂 watcher + Done 分支关连接 +
  取消收场走取消判据）；
- containerbackend/dockersessionexec.go / k8sjobsessionexec.go：请求在途时被取消
  ⇒ 按**取消**上抛，不再按「引擎不可达」（基础设施故障）上抛——取消中的请求失败
  不是引擎故障（判据已定＝取消；exec 实例可能已被启动，进程级后果由容器生命周期
  兜底，与墙钟收场同一口径）；
- containerbackend/dockersessionfake_test.go：假引擎补 execStreams 计数（101 应答
  **发出后**计数）——取消用例据此在**读侧阻塞中**取消（留一段收口时间让客户端把
  应答收完），不靠 sleep 猜时机；
- 新增 containerbackend/session_cancel_test.go：两条用例（Docker hijack 与 K8s
  websocket），替身是「Read 永久阻塞、只有 Close 能醒」的真实形态
  （fakeDockerHost 的 hang / fakeKube 的 sessExecHang）。
验证：
- TestDockerSessionCancelClosesStream / TestK8sSessionCancelClosesStream：断言调用
  方取消后 Exec 在有限时间内返回 cancelled（errors.Is(err, context.Canceled)），
  而不是传输故障/终态不可判，更不是挂死；
- 反向验证（变异）：把两处 watcher 的「取消 ⇒ 关流」分支去掉（修前形态）⇒ 用例
  转红，报错原文：「调用方取消后 Exec 必须在有限时间内返回（不得挂死到远端进程自然
  退出）」（该次运行耗时 5.16s——正是 issue 描述的「Cancel 挂死到远端进程自然
  退出」；恢复后两条用例 0.47s 通过）；
- CI 上首跑暴露的一处竞态已修：取消若落在「exec 启动请求在途」，原实现报的是
  「引擎不可达」（基础设施故障）——现在按取消上抛（见上），用例另留 150ms 收口
  时间确保取消落在读侧；
- 既有墙钟收场用例（dockersession_test.go TestDockerSessionBudget、k8sjobsession_test.go
  「客户端墙钟：通道挂起时收场」）全部照常绿（判据顺序未动）；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿，
  go test -race ./containerbackend/ -count=1 全绿；
- 站点生成页按仓内流程重新生成（生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未改取消语义本身（who decides what 归 kernel/procx）：本单只把「取消传到流」这
  最后一段接上；
- 未做进程级收场：hijack 关了连接后远端进程可能仍在跑（容器活着它就活着）——
  这是另一层（进程级预算请调用方在 argv 里自管），按 issue 边界本切片先保「调用方
  不等死」；
- 未改 externalharness/container 的 fakeSession：它替的是**契约**（取消即返回），
  换替身不会增加覆盖（只会挂死）——病灶在 containerbackend 这一层，已由新的
  「阻塞流」用例钉住；
- 未做真引擎实测：判据面是假引擎（httptest + hijack/websocket 替身）；真 Docker /
  真集群上的取消传播行为需真机复跑。
Refs #122

### 修复(containerbackend/docker)：一步式 Exec 接上 ExecutionID 幂等契约——重试不再产生双份作业（#121）

kernel backend.Job.ExecutionID 的幂等契约（后端用它派生稳定资源名并在创建前对账
……不会产生第二份作业）在三份任务式后端里，唯独 Docker 一步式缺席。issue #121。
现状（probe）：
- containerbackend/docker.go 的 Exec 全程不读 j.ExecutionID；
- create：容器名是 "gak-" + 纳秒随机（不对账、不打标签）——「创建已发出但响应
  丢失」的重试按另一个名字建第二份容器；
- 对照（机制都是现成的）：K8s 一步式 k8sjobidem.go 全套（确定性作业名 +
  harness.io/execution-id 标签 + 对账先行）、Docker 会话面 dockersession.go
  （确定性派生容器名 + reconcileSessionContainer 对账 + 打标）。
影响：Docker 后端上「创建已发出但响应丢失」的重试 = **同一业务动作第二份容器
在跑**（副作用双施），TTL/清理都不兜这层；与 kernel 契约文本不符，也与同一
引擎的会话面行为不一致。
改动（机制与 K8s 一步式同一张，不新发明）：
- 新增 containerbackend/dockeridem.go（与 k8sjobidem.go 同一放置纪律）：
  - oneShotContainerName：ExecutionID 非空 ⇒ 确定性派生容器名（gak-job- 前缀 +
    散列尾，与 K8s 一步式作业名**同一张派生表**——同一业务动作在两个后端派生
    同名，对账互不误伤）；空 ⇒ 纳秒随机名（非幂等路径，契约已声明）；
  - reconcileOneShotContainer：创建前按派生名 inspect——404 ⇒ 照常创建；命中且
    execution-id 标签相符 ⇒ 接管既有容器等它的终态（返回既有作业的结果，不
    重跑）；标签不符 ⇒ 拒绝（绝不动别人的容器）；查询失败 ⇒ 拒绝（fail-closed）；
  - containerOwnedBy：标签核对判据抽成**一张两处用**（一步式作业面 / 会话驻留
    面），会话面原判据改走它（口径同一）；
  - mergeDetail：幂等事实（execution_id / reconciled）进 Detail（与 K8s 一步式
    同一张表，宿主按键读）。
- containerbackend/docker.go：Exec 走「对账 → 创建/接管 → 启动 → wait → logs →
  清理」；创建带 execution-id 标签；容器名被占（409）⇒ 对账与创建之间的竞态
  窗口，补一次对账后接管（与 K8s 的 409 落点同一纪律）；**创建结果不明（传输
  失败/5xx）⇒ 不删容器**（可能已被并发重试接管并启动，删了会砍掉在跑的作业
  ——与 K8s 的 uncertain 落点同一 fail-safe 姿态）；接管既有容器时按「启动过
  没有」决定要不要替它启动（原创建者在「创建应答丢失」时从没走到 start，它还
  是惰性的）；start 容忍引擎的 304（已在跑 = 幂等启动，不是错误）；收尾按容器
  ID 删（不按名字误删后来者）。
- containerbackend/dockersession.go：inspect 切片补容器 ID 与 StartedAt（从未
  启动的容器 StartedAt 是零值时间——「建了没启动」与「跑完了」的分界）；会话
  对账改走共享的归属判据。
- containerbackend/containerbackend_test.go：假引擎升级为**容器名册**（双键
  id/name），并补三个仿真面：createLost（创建落对象后回 504 = 应答丢失）、
  createRace（并发创建者先到 ⇒ 创建回 409）、名字被占回 409。
验证：
- 新增 containerbackend/dockeridem_test.go（七条用例）：
  TestDockerExecResponseLostRetry（验收 1+2：应答丢失后重试 ⇒ 引擎里只有一份
  容器、重试返回既有作业的结果且 Detail.reconciled=true）、
  TestDockerExecReconcileBeforeCreate（验收 3：已存在时不发创建请求）、
  TestDockerExecExecutionIDStableName（验收 4：同一标识派生同名）、
  TestDockerExecConcurrentCreateRace（409 竞态窗口 ⇒ 补对账后接管）、
  TestDockerExecExecutionIDLabelBinding（容器名与标签都绑定执行标识）、
  TestDockerExecForeignContainerRefused（同名但标识不符 ⇒ 拒绝且不动它）、
  TestDockerExecWithoutExecutionID（空标识保持非幂等现状）；
- 反向验证（变异）：①把 Exec 的对账关掉（条件改成恒假，即修前形态）⇒ 用例
  转红，报错原文：「重试后引擎里只允许一份容器（创建请求总共一次）：2」——
  正是 issue 描述的「重试产生双份作业」；②把创建的执行标识标签去掉 ⇒ 转红：
  「重试必须接管既有容器：containerbackend: 对账命中同名容器
  gak-job-run-42-a1b2c3-12db7873efae 但执行标识不符（got="" want="run-42-a1B2c3"）
  ——拒绝，绝不动别人的容器」；恢复后两绿；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿，
  go test -race ./containerbackend/ -count=1 全绿；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——
  生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未给「创建结果不明」的孤儿容器加 TTL/reaper 兜底：Docker Engine 没有原生
  TTL（会话面的兜底是进程内 reaper），本单只保「重试接管不双份」；宿主侧
  运维（docker rm）兜底这一层，与会话面已有的边界声明同一口径；
- 未把终态结果跨进程持久化（重试拿到的是**在跑/已跑完的容器**的结果，不是
  历史账本）——业务级去重归宿主与 SideEffect 台账，本仓只兑现机制面；
- 未做真 Docker 引擎实测：判据面是假引擎 + 合成容器名册；真引擎上的
  「按名 inspect / 304 / 409」行为需真机复跑（用例已按引擎契约建模）。
Refs #121

### 修复(containerbackend/k8s)：409 冲突落点复核 execution-id 标签——不对别人的对象等终态（#132）

K8s 两条路径上，对账命中都核对 executionIDLabel（「绝不对别人的对象等终态」），
但 409 冲突落点跳过了这道复核。issue #132。
现状（probe）：
- containerbackend/k8sjob.go：创建 409 ⇒ reconciled = true，补读一次对象 UID 就开始
  对着它等终态，**不核对命中对象的标签**；
- containerbackend/k8sjobsession.go：同款形态（409 后补读 Pod UID 继续建会话）。
风险面：作业名由 k8sStableJobName(ExecutionID) 确定性派生 ⇒ 需要同 ExecutionID 才
同名，风险低；但标签复核存在的意义正是防「同名的非本 executions 家族对象」（集群
里别的控制器/人工创建的同名对象、标签缺失的历史对象），409 路径在这类形态下会对着
一个非本动作的对象等终态、**并按 UID 前置条件删它**（UID 就是它的 ⇒ 前置条件拦
不住）——与同仓对账闸的判据不对称。
改动（判据不动，只把 409 窗口接进同一套复核）：
- containerbackend/k8sjob.go：409 落点补读对象后核对 executionIDLabel == j.ExecutionID
  ——不符 ⇒ fail-closed 拒绝（ErrAPICall，文案与 k8sReconcileJob 同一口径：
  「执行标识不符……不对别人的对象等终态」）；复核读不到（查询失败）/ 对象已不存在 ⇒
  同样拒绝（无法确认归属 ⇒ fail-closed，与对账闸「查询失败 ⇒ 拒绝创建」同一纪律）。
  拒绝路径上不设 jobUID ⇒ 收场时**不会**按 UID 删掉那个对象（本次创建的禁网策略仍
  照常回收，不留孤儿策略）。
- containerbackend/k8sjobsession.go：同款复核（Pod 面），不符 ⇒ 拒绝建会话 + 回收
  本次创建的策略；读不到/已不存在同样拒绝。
- containerbackend/k8sjobfake_test.go / k8sjobsessionfake_test.go：假集群补 409 归属
  仿真面（jobConflictLabels / podCreateStatus / podConflictLabels）——用来造「同名
  但不带执行标识标签」的对象（历史对象 / 别的控制器建的）。
验证：
- 新增 containerbackend/k8sconflict_test.go 两条用例：TestK8sExecConflictForeignObjectRefused
  （一步式：409 命中非本执行标识的作业 ⇒ 拒绝、不删它、复核之外不再轮询）、
  TestK8sSessionConflictForeignPodRefused（会话面：409 命中非本执行标识的 Pod ⇒ 拒绝、
  不删它、本次创建的策略照常回收）；
- 反向验证（变异）：把 k8sjob.go 的 409 落点回退成修前形态 ⇒ 用例转红，报错原文：
  「409 命中非本执行标识的作业必须拒绝（fail-closed），不得对着它等终态」（该次运行
  耗时 30s——正是坏实现对着别人的对象死等终态的症状）；把 k8sjobsession.go 回退 ⇒
  「409 命中非本执行标识的 Pod 必须拒绝，绝不对着它建会话」；恢复后两绿；
- 既有幂等用例（k8sjobidem_test.go：409 同标识竞态路径、响应丢失重试、名字稳定性、
  标签绑定）全部照常绿；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——
  生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未改命名派生与对账判据本体（归 kernel/同仓既有机制，本单只把 409 窗口接进复核）；
- 未放宽 409 落点的 fail-closed 姿态：复核读不到也拒绝（宁可响亮失败，不对着身份
  不明的对象等终态）；
- 未做真集群实测：判据面是假 apiserver（httptest）；真实集群里 409 落点的标签
  复核行为需真机复跑。
Refs #132

### 修复(containerbackend)：挂载判据补平台边界声明——Windows 宿主不受支持要说清楚（#135）

MountPolicy 的判据是 POSIX 语义（绝对路径 + 两端不含「:」），面向 Linux 引擎。
Windows 宿主上的路径（盘符 "C:\data"）必然命中「:」一票拒绝 ⇒ Windows 宿主上
的挂载**整体不可用**。issue #135。
现状（probe）：
- containerbackend/mountpolicy.go:50-58：形态判据一票拒绝「:」、path.Clean/path.IsAbs
  判绝对路径——两条各自都对（引擎目标是 Linux 容器），叠加效果是「Windows 宿主 +
  挂载 = 全部拒绝」；
- 但 MountPolicy 注释与包文档只论证了 Linux 语义，没写这条平台边界；
- 宿主在 Windows 上装配挂载拿到的是「含『:』」的误导性错误（真实原因是平台
  不支持，不是声明含冒号）。
改动（判据不动，只补声明面与解释面）：
- containerbackend/mountpolicy.go：文件头与 MountPolicy 注释补「平台边界」一节
  （本后端面向 Linux 引擎；Windows 宿主路径不支持挂载；fail-closed 正确但不
  假装覆盖）；新增 windowsHostHint(goos)：Windows 宿主上给形态错误追加一句
  「当前宿主是 Windows：…Windows 宿主路径不受支持（盘符含「:」）」，别的平台
  不加（不制造噪声）。goos 入参是为了判据面可测（CI 跑在 Linux 上，Windows
  形态的文案也得被用例钉住）；
- containerbackend/docker.go：包文档补同一节边界声明（宿主视角的第一落点）。
- 判据本身**一字未动**：仍是一票拒绝、仍是 ErrMountDenied、仍是创建阶段拒绝
  （先于任何引擎调用）；**不引入 filepath 改造**（那等于宣布支持 Windows 挂载，
  是另一个话题）。
验证：
- 新增用例 containerbackend/mountpolicy_test.go 的 TestMountPolicyWindowsHostBoundary
  四条子用例：判据不动（Windows 宿主路径照旧 ErrMountDenied 拒绝）/ Windows 宿主
  必须补平台提示 / 非 Windows 宿主不加噪声 / 两种命中形态可分辨（盘符含「:」
  vs 相对路径非绝对）；
- 反向验证（变异）：把 windowsHostHint 改回恒返回空串（修前形态）⇒ 用例转红，
  报错原文：「Windows 宿主上必须补平台提示（真实原因是平台不支持，不是声明含
  冒号）」；恢复后转绿；
- 文案原文（darwin 宿主，平台提示按设计不出现）：「挂载 "C:\\data"→"/data"
  含「:」——会被引擎当 bind 选项解析: containerbackend: 挂载被安全策略拒绝」；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——
  生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未改判据：fail-closed 与「Windows 宿主路径整体拒绝」的**结果**一字未动；
- 未引入 filepath 改造（那等于宣布支持 Windows 挂载，属另一个话题）；
- 未在 Linux 宿主上追加 Windows 提示（不制造噪声：静态边界声明已在文档面，
  动态提示按宿主平台给）；
- 未做真机/真凭据实测：判据面是假引擎 + 合成声明；真实 Windows 宿主上的
  文案形态需在 Windows 机器上复跑（用例已按 goos 入参钉住该分支）。
Refs #135

### 修复(externalharness)：ExecutionID 从 ExecutionRef 透传进 Invocation——容器幂等链路不再是死路（#120）

externalharness.Invocation.ExecutionID 的文档承诺与实现断裂：全仓没有任何生产代码给它赋值，容器 Runner 的幂等链路在真实接线中是死路。issue #120。
现状：
- externalharness/adapter.go 的字段文档明写「Executor 从 delegate.ExecutionRef 填入；容器 Runner 可据此派生稳定资源名/幂等键」；
- externalharness/executor.go Start() 收到 ref delegate.ExecutionRef 后从未把 ref.Execution 写进 inv.ExecutionID（全文件 0 处引用 ExecutionID）；
- ⇒ 容器 Runner 的派生分支 `if spec.ExecutionID == "" && inv.ExecutionID != ""` 在真实流里恒假，SessionSpec.ExecutionID 恒空、SessionCall.CallID 恒为空串；
- ⇒ 每次经容器 Runner 的执行都落在**非幂等路径**上：创建响应丢失后重试会产生第二份驻留环境（仅 TTL 兜底回收，前一份白占）；Detail["call_id"] 对账锚恒空，宿主无法按 execution 归并。与 AGENTS.md 的幂等纪律（跨副本接管靠稳定键）相悖，而文档声称已兑现。
改动：
- externalharness/executor.go Start()：adapter.Invocation(...) 之后补 `inv.ExecutionID = string(ref.Execution)`——身份由 kernel 铸造（delegate.ExecutionRef），本仓只做**透传接线**，不发明第二套身份；
- 身份只有一处来源：Adapter 自填的同名字段一律被覆盖（两个身份源就是两套口径）；
- 核对并写明 inv.Session 的口径（issue 建议切片 1 的第二个问句）：它是**外部执行体侧**的会话标识（Harness 自己的会话，由宿主经 Request.Constraints 带入），不是委派身份，也不在 kernel 的 ExecutionRef / Request 里 ⇒ 仍归 Adapter 自填，与 ExecutionID 不是一回事 ⇒ 不改。
验证：
- 新增 externalharness/container/runner_test.go 的端到端用例 TestExecutorExecutionIDReachesContainerSpec（Executor.Start → 容器 Runner）：断言 ① Invocation.ExecutionID == "exec-1"（身份从 ExecutionRef 透传）② SessionSpec.ExecutionID 非空、派生成 "harness-" 前缀的合法标签（spec.Validate 绿）③ SessionCall.CallID == "exec-1"（对账锚不再恒空）④ 同一 ExecutionRef 重跑派生的幂等键**稳定** ⑤ 不同 ExecutionRef 派生**不同**幂等键；
- 变异验证（先红后绿）：把 `inv.ExecutionID = string(ref.Execution)` 改回不赋值 ⇒ 用例红，报错原文复现 issue 症状（`Invocation.ExecutionID = ""，want "exec-1"（身份没从 ExecutionRef 透传）`）；恢复后绿；
- 既有 runner_test 的手工注入（ExecutionID: "exec-1"）保留为**单测面**（直接测 Runner 的派生逻辑），端到端面由新用例覆盖；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；站点生成页按仓内流程重新生成。
未做：
- 未改 kernel 侧 delegate 契约（身份铸造归 kernel，本仓只做透传接线，issue 边界）；
- 未改 adapter.go 的 Invocation.Session 口径（外部会话归 Adapter，结论见上）；
- 未改容器 Runner 的派生逻辑（stableExecutionID 已在，断点只在 Executor 一行）；
- 未改 SessionCall.CallID 的语义（它一直就是执行身份，问题是取值恒空，现在通了）；
- 未做真容器 / 真集群实测：判据面是仓内 fake 会话 + fake 后端（对账先于创建的机制在 containerbackend 侧，本单只保证 ExecutionID 能到达它）；真引擎面由 CI 的既有集成作业覆盖。
Refs #120

### 修复(externalharness/container)：完成优先——已跑完的执行不再被改判成 cancelled/timeout（#134）

容器 Runner 在收尾瞬间用 ctx 的事后状态改判结果：进程已正常跑完、结果已在手，却因 ctx 恰在那一瞬间被取消/到期被打上「没跑完」的标记。issue #134（正文标注「待确认是否有意」，二选一）。
现状（externalharness/container/runner.go）：
- `if timedOut(res, callCtx) { out.TimedOut = true }` 与 `if ctx.Err() == context.Canceled { out.Cancelled = true }` 是在**执行结果已经在手之后**才去看 ctx 的状态；
- ⇒ 结果、退出码、输出都在（res.OK=true / ExitCode=0 / stdout 完整），却被 Executor 的 applyProcessFacts 改判成 cancelled/timeout + partial——Detail 里的事实（result 已产出）与分类（cancelled）自相矛盾。
裁定（对齐 procx 侧既判口径，issue 正文倾向对齐 procx）：
- procx（oekit/pkg）的口径：超时/取消只在**执行失败路径**上分类——进程自己正常跑完（waitErr == nil）时**不看 ctx 的事后状态**（收尾瞬间 ctx 被取消/到期不改判）；非零退出、被中止的失败路径才按 ctx 分类（本地 deadline 先判 → ErrTimeout，调用方取消 → ErrCanceled）。
- 故取 issue 的第 2 条「完成优先」：执行体**自己正常跑完**（无执行错误 + res.OK）时不再叠加 ctx 的事后标记；执行失败路径（非零退出 / 预算到点 / 通道报错）才判。
- 后端自报的墙钟预算超限（Result{OK:false, Detail{budget_exceeded:"wall_clock"}}，三份容器实现的收场面）是**执行事实**，不是竞态改判——照旧认 timeout。
改动：
- externalharness/container/runner.go：新增 completed(execErr, res)（干净完成的判据）与 budgetExceeded(res)（后端自报的预算超限事实）两个小函数；把超时/取消判定收进 `if !completed(execErr, res)` 门内；
- externalharness/container/runner.go：timedOut 拆出「后端事实」与「ctx deadline」两层，判定口径不变，只是把事实与事后状态分开；
- 语义变化仅限 issue 指出的那个窗口：执行体已正常跑完时，ctx 在收尾瞬间被取消/到期不再改判结果。截断 / 超时 / 取消的其余判定口径、Executor 侧的进程事实覆盖机制不动（issue 边界）。
验证：
- 新增 externalharness/container/runner_test.go 两条回归用例：TestRunnerCompletionWinsOverLateCancel（执行体跑完后、返回结果前取消 ctx ⇒ 断言不出现 Cancelled/TimedOut、结果与退出码不动）、TestRunnerCompletionWinsOverLateDeadline（本地墙钟到点与执行体收尾同一时点、且执行体交回成功结果 ⇒ 断言不出现 TimedOut）；
- fakeSession 加 execHook 钩子（竞态窗口只能靠它在返回结果前触发取消/到期来稳定复刻，不用 sleep 撞时序）；
- 变异验证（先红后绿）：把判定门改回旧实现（不看完成事实）⇒ 两条全红，报错原文复现 issue 症状（`已跑完的执行被改判成 cancelled: {Stdout:done Stderr: ExitCode:0 TimedOut:false Cancelled:true ...}`、`已跑完的执行被改判成 timedout: {... TimedOut:true ...}`——结果与退出码都在，却被标成「没跑完」）；恢复后绿；
- 既有 TestRunnerMapsTimeoutAndTruncation（后端自报 budget_exceeded ⇒ timeout）与 TestRunnerMapsCancel（取消 ⇒ cancelled）保持绿；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；站点生成页按仓内流程重新生成。
未做：
- 未改 procx 侧（oekit/pkg 的既有口径就是本单对齐的基准）；
- 未改 Executor 的 applyProcessFacts（进程事实覆盖机制不动，issue 边界）；
- 未改后端自报预算超限的判定（那是执行事实，与竞态无关）；
- 未做真容器 / 真集群实测：判据面是仓内 fake 会话（该竞态窗口无法用真后端稳定复现，procx 侧同样把判据抽成函数逐条钉死）；真引擎面由 CI 的既有集成作业覆盖。
Refs #134

### 修复(externalharness)：字节边界截断回退到码点边界——中文输出不再被腰斩（#133）

三处按**字节**截断的路径会把多字节 UTF-8 切在码点中间，产出非法 UTF-8 进用户可见面。issue #133。
现状：
- externalharness/executor.go tail()：`"…" + s[len(s)-limit:]`（stderr 尾部 → Reason）；
- externalharness/codex_parse.go truncateText()：`s[:max] + "…"`（不可解析的 JSONL 行样本）；
- externalharness/container/runner.go：`out.Stdout[:inv.MaxStdout]`（容器 stdout 采集上限）。
⇒ 外部执行体的输出是任选编码的字节流，中文（UTF-8 三字节/字）在切点落在码点中间时被腰斩：下游 JSON 序列化产出 \ufffd 替换符，事件面 / Trace / 宿主日志里的截断样本不可读、不可 grep。
改动：
- 新增 externalharness/truncate.go：TruncateHead / TruncateTail 两个共用小工具——先按字节上限粗切，再按 utf8.RuneStart 对齐码点边界（头部往回退、尾部向前找起点）；口径与 oekit/pkg procx 的 tailSnippet 同源（oekit/pkg#419 / agent#57 的判词）；
- 三处改调共用工具：executor.go tail()、codex_parse.go truncateText()、container/runner.go 的 stdout 采集上限截断；
- 长度语义按字节保留（内存上限不吃亏），只修边界：回退只会让结果更短（最多少一个码点），不会超过上限；
- StdoutTruncated 标记语义不变（截断事实照旧结构化透出）。
验证：
- 新增 externalharness/truncate_test.go：TestTruncateHeadKeepsRuneBoundary / TestTruncateTailKeepsRuneBoundary（切点故意落在汉字中间 ⇒ 断言结果仍是合法 UTF-8 且切点对齐码点边界）、TestTruncateKeepsShortInputUntouched、TestTruncateKeepsASCIIIntact、TestTailKeepsRuneBoundary（Reason 侧）、TestTruncateTextKeepsRuneBoundary（codex 样本侧）；
- externalharness/container/runner_test.go 新增 TestRunnerStdoutTruncationKeepsRuneBoundary（4 字节上限 + "你好世界" ⇒ 断言 stdout 截成合法的 "你" 而非半个字）；
- 变异验证（先红后绿）：把三处改回按字节硬切 ⇒ 五条用例全红，报错原文含非法 UTF-8 字节（`tail() 的结果不是合法 UTF-8: "…\xb8\xad中中中…"`、`截断后的 stdout 不是合法 UTF-8: "你\xe5"`）；把共用工具改回按字节硬切 ⇒ 工具级用例同样全红（`截断结果不是合法 UTF-8: "外部\xe6"`）；恢复后全绿；
- GOWORK=off go build ./... / go vet ./... / go test ./... -count=1 全绿；站点生成页按仓内流程重新生成（packages.md / llms.txt）。
未做：
- 未改截断上限值与触发面（issue 边界：只修码点安全）；
- 未改输入本身是坏字节时的行为（不猜编码、不修复非法输入，只保证不把完整码点切成两半）；
- 未改 procx 侧（oekit/pkg 的 tailSnippet 已是同款口径，本仓只对齐不重写）。
Refs #133

- 文档(changelog)：预写 v0.14.3 待发版段（外部执行面 + 容器后端 + 错误约定 + 并发口径）

本段覆盖自 v0.14.2 之后的 10 条修复，按生成器口径渲染（--next-version v0.14.3）：
- #133 externalharness 字节边界截断回退到码点边界（中文输出不再被腰斩）
- #134 externalharness/container 完成优先：已跑完的执行不再被改判 cancelled/timeout
- #120 externalharness Invocation.ExecutionID 从 ExecutionRef 透传（容器幂等链路不再是死路）
- #121 containerbackend/docker 一步式 Exec 接上 ExecutionID 幂等契约（重试不再产生双份作业）
- #122 containerbackend 会话 Exec 调用方取消必须关流（Cancel 不再挂死到远端退出）
- #132 containerbackend/k8s 409 冲突落点复核 execution-id 标签
- #135 containerbackend MountPolicy 补 Windows 平台边界声明与文案
- #125 errors 构造出口单点化（stdlib errors / fmt.Errorf 归口 oekit/pkg/errors）
- #127 cluster worker 静默失败给出观测出口（OnWorkerError + 节流上报）
- #128 workflow runState 并发声明与实现对齐（锁外只走锁保护读面）
本提交只改 CHANGELOG.md 与站点投影生成物（site/src/.vuepress/public/llms.txt、
site/src/reference/releases.md），不改任何生产代码；历史段的手写发布说明原样保留
（纯增量）。


## [v0.14.2] — 2026-12-08

### 修复(cluster)：等待起点按投递顺序排队——同会话并发投递不再拿到别人的结果

等待起点（本次投递前的事件面水位线）是**每次投递**的属性，而 sessionID 是长期会话身份——同一会话的第 2 轮与第 1 轮共用一个 ID。issue #126。
病灶：baselines 是**每会话单槽** ⇒ 后一次投递覆盖前一次的起点 ⇒ 先到的等待方从后一轮的起点开始扫，先撞上后一轮的结果——拿到的是别人的结果（fail-open 但答非所问）。WaitSince 只按 sessionID + 事件类型匹配，没有轮次归属。
改动：
- cluster/cluster.go baselines 由单槽 map[string]uint64 改为**队列** map[string][]uint64：同会话内第 N 次投递 ↔ 第 N 次等待，一一配对；等待**成功**才消费起点（超时/取消不消费——重试仍从同一起点等，起点是「本轮」的锚）；
- cluster/cluster.go Submit/Wait/Run 与包注释补边界声明：**同一会话的并发投递不受支持，宿主须按会话串行化投递与等待**（执行侧本就按「一会话一副本」判据，taskboard：进行中 ⇒ ErrTaken）；本单只关等待归属面，不动执行侧语义；
- cluster/cluster.go Submit 加「未消费等待起点」上限（64）：堆到上限就**响亮拒绝**新的投递（且在投递之前拒，不留「没有等待起点的作业」）——静默丢起点会让那一轮的结果被下一次 Wait 误取。
未做（issue 建议切片 2，属超单仓范围，待人工定夺）：
- 未做「投递时铸造 correlation ID 进 Result 事件载荷、Wait 按 ID 过滤」的结构口径：结果事件载荷是**跨仓事件面契约**（pgstore 事件消费方要对账），taskboard.Task 又没有 payload 字段（契约面归 kernel），改它要跨仓对账 + 内核契约评估——本单只做等待归属面的仓内收口，不自行扩大范围；该切片的取舍已在本单的 issue 回执里标记待人工定夺。
验证：
- 新增两条回归用例（cluster/pg_cluster_wait_test.go，真 PostgreSQL）：TestClusterWaitRoundAttribution（同会话两轮投递 ⇒ 第一个 Wait 拿第一轮、第二个 Wait 拿第二轮）、TestClusterSubmitRejectsTooManyPendingWaits（未消费的等待起点堆到上限 ⇒ 响亮拒绝新的投递）；
- 反向验证：把起点登记改回单槽覆盖 ⇒ TestClusterWaitRoundAttribution 转红（第一次等待拿到第二轮的结果：got="第二轮" want="第一轮"），与 issue 描述的「拿到上一轮的结果」同形；还原后转绿；
- GOWORK=off go vet ./... / go build ./... / go test -race ./... -count=1 全绿（含真 PG 容器）；六个样例全部跑通；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
Refs #126

### 修复(containerbackend)：输出收集面三缺陷——k8s 帧长闸 / 超时输出回收 / 会话面无界声明

containerbackend 的输出收集面有三处不一致与一处无界声明缺口。issue #131。
1) k8sReadFrame 按线上长度无上限分配（P0）：
   帧头长度直取线上值后 make([]byte, length) ⇒ 帧错位 / 服务端异常时一个垃圾长度即触发巨分配（OOM/崩溃）；uint64 超 2^63 时 int64 转换翻负，make 直接 panic（makeslice: len out of range）。同文件错误消息路径用 LimitReader(1<<12) 克制作风，读取面同样该有闸。
   改动：新增 k8sMaxFrameSize（8 MiB）帧长闸 + ErrFrameTooLarge 哨兵；越界按协议错误断链——不分配、不截断（截断会把「坏帧」伪装成「短输出」）；k8sPumpExec 把协议违规**带出原因**（不混成「连接断 = 未收到终态」）。
2) Docker 一步式墙钟超时丢弃已产出输出：
   超时分支直接返回 Result{OK:false, Stderr: 墙钟说明}，**不读 logs** ⇒ 超时前容器已产出的 stdout/stderr 全丢，排障现场没了。容器此刻已被 SIGKILL 但还在（本函数返回才 remove）⇒ 日志读得到。
   改动：超时分支先读 logs 再返回（读日志用脱离取消的 ctx——此刻 ctx 已被墙钟取消，不脱离则请求立刻失败）；容器 stderr 与 stdout 一并带回，墙钟标记留在 Detail["budget_exceeded"]=wall_clock；回收失败不静默，写进 stderr。
3) 会话面无界缓冲无声明：
   一步式有 Capable() 如实自报「兜不住输出截断」（要求 MaxBytes 时返回 false），会话面没有等价声明——SessionCall 无 MaxBytes，三份实现都把输出原样累积、原样带回 ⇒ 一条无界输出的命令能把宿主进程内存打爆。
   改动：containerbackend/session.go 的包注释与 SessionCall 文档补「输出无上限，宿主须自行约束」的边界声明；**不加 MaxBytes 字段**（加了涉及三后端兑现，属另行裁定，issue 边界已声明）。
验证：
- 新增回归用例（containerbackend/output_collect_test.go）：TestK8sReadFrameLengthGate（正常帧照读 / 127 形态长度翻负 / 127 形态超上限 / 126 形态不误伤）、TestK8sPumpExecProtocolErrorPropagates（协议违规带出原因）、TestDockerExecWallClockKeepsProducedOutput、TestDockerExecWallClockRecoversStderr；
- 反向验证：去掉帧长闸 ⇒ 用例 panic（makeslice: len out of range，与 issue 描述的「垃圾长度即巨分配/崩溃」同形）；只回退 docker.go ⇒ 两条超时用例转红（stdout=""，已产出输出丢失）；还原后全绿；
- GOWORK=off go vet ./... / go build ./... / go test -race ./... -count=1 全绿（含真 PG 容器）；六个样例全部跑通；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未给 SessionCall 加 MaxBytes 字段（涉及三后端兑现，属另行裁定——issue 边界）；
- 未给日志读取（docker.go 的 io.ReadAll）加输出上限：一步式的无界输出由 Capable() 的诚实自报兜着（要求 MaxBytes 时返回 false），本单只补会话面的声明面；
- 未做真机/真凭据实测：判据面是假引擎 + 合成帧；真 Docker / 真 K8s 集群的行为需真机环境复跑。
Refs #131

### 修复(bridge/llmchat)：流式工具片段的 index 按调用身份分配——指针 map 是死逻辑

流式工具片段的归并键只有 index（chat.DeltaAggregator 严格按 f.Index 归组，Index<0 的片段被丢弃），而旧实现拿**指针**当 map 键。issue #129。
病灶：
- sr.Recv() 每次返回新对象 ⇒ &msg.ToolCalls[i] 逐条新分配 ⇒ map[*schema.ToolCall]int 恒不命中，「命中就复用」的分支是**死逻辑**；
- 恒不命中之后，Index==nil 的兜底给每片发一个递增新 index ⇒ 同一个逻辑调用被拆成 N 个残缺调用（参数拼不全、ID 丢失）。主流适配（OpenAI/Claude 流式）都填 Index，当前不触发；eino 适配器面不保证所有供应商都填，一旦命中即静默碎片化。
改动：
- bridge/llmchat/llmchat.go chatStream：删掉指针 map，index 分配改成三档口径——
  1. 适配器填了 Index ⇒ 直接用（它就是适配器给的归组键），同时把 ID→index 记进身份表（有的适配器只在首片填 Index、后续片只带 ID，靠这张表归回同一次调用）；
  2. 没填 Index 但有 ID ⇒ 按**调用身份**归组：同 ID 的片段归同一 index，参数能拼全；
  3. 既没 Index 也没 ID ⇒ 片段归属不可判定 ⇒ fail-fast 显式报错（「适配器未填 Index/ID，流式工具归并不可靠」），绝不静默碎片化；
- 兜底 index 不与已见的显式 index 撞号（显式 index 会把兜底计数器顶上去）。
验证：
- 新增四条回归用例（bridge/llmchat/llmchat_stream_index_test.go）：TestStreamToolCallNoIndexGroupsByID（同 ID 无 Index ⇒ 归成一次调用、参数拼全）、TestStreamToolCallNoIndexDistinctIDs（不同 ID ⇒ 归成两次、参数不互串）、TestStreamToolCallIndexOnlyOnFirstFragment（只在首片填 Index ⇒ 后续片归回同一次调用）、TestStreamToolCallNoIndexNoIDIsError（无 Index 无 ID ⇒ 显式报错）；
- 反向验证：还原旧实现 ⇒ 四条全红（同 ID 片段被拆成 2 次、不同 ID 被拆成 3 次、只在首片填 Index 的被拆成 2 次、无 Index 无 ID 不报错）；还原后全绿；
- bridge 嵌套模块内 go build / go vet / go test 全绿（llmchat、einotool、einochat/convert）；主 module 未受影响（本单只改 bridge 内的文件）；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，packages.md / llms.txt 必须同步）。
未做：
- 未改归并判据本身（chat.DeltaAggregator 按 Index 归组的规则不动——issue 边界：本单只修片段的 index 分配面）；
- 未给 bridge 模块引入 oekit/pkg/errors 直接依赖：本文件沿用既有 stdlib errors（bridge/go.mod 里 oekit/pkg 仍是 indirect），错误处理统一由 #125 处置，本单不擅自抬依赖地板；
- 未做真机/真凭据实测：判据面是合成流替身（eino schema.Pipe），未接真供应商。
Refs #129

### 修复(agentloop)：模型失败路径 res.Status 落 failed——与输出契约失败路径同一口径

模型调用失败路径发 session_status{failed} 事件、落终态快照，但 st.res.Status 从未赋值 ⇒ 返回的 Result 自述仍是 running（初始值）。issue #130。
违反的契约：本包的口径纪律是「事件 / 快照 / Result 三处一张皮」。输出契约失败路径（OutputValidator 分支）就是照这条写的——先落 st.res.Status = contract.StatusFailed，再发事件、再提交快照。模型失败路径漏了这一步 ⇒ 以 res.Status 为准的调用方（事件监听侧、Result 聚合侧、测试断言侧）拿到的是一份自述 running 的失败结果，与快照、事件两张皮。
改动：
- agentloop/loop.go drive() 模型失败路径：emit 之前补 st.res.Status = contract.StatusFailed（与 OutputValidator 路径逐字对齐）；
- agentloop/loop.go drive() 审批闸失败路径：同样「发 failed 事件但不落 res.Status」——按 issue 切片 2「盘点 drive() 里其它 return st.res 的失败路径」一并对齐（该路径刻意不提交快照，但事件说 failed ⇒ Result 也得说 failed）；
- 其余失败路径已逐个核对：ctx 取消路径落 cancelled、预算闸路径落 timed_out，均已落值，无需改动；状态词表未动（归 kernel contract）。
验证：
- 新增两条回归用例（agentloop/loop_status_test.go）：TestModelFailureResultStatusFailed（模型失败 ⇒ res.Status == failed）、TestApprovalGateFailureResultStatusFailed（闸失败 ⇒ res.Status == failed）；
- 反向验证：撤掉两处赋值 ⇒ 两条全红（got="running" want=failed），与 issue 描述的「Result 自述 running」逐字同形；还原后转绿；
- GOWORK=off go vet ./... / go build ./... / go test -race ./... -count=1 全绿（含真 PG 容器：GAK_PGREF_DSN 指向本地一次性 postgres:16-alpine）；
- 六个样例（simple/workflow/react/multiagent/longrunning/external-harness）全部跑通；
- 站点生成页按仓内流程重新生成（node site/scripts/gen_reference_pages.mjs——生产代码行数变了，
  packages.md / llms.txt 必须同步，否则 site 作业判红）。
未做：
- 未改状态词表与终态判定（归 kernel contract，本仓不发明第二套）；
- 未改「审批闸失败不提交快照」的中途失败语义（issue 边界：只统一 Result 自述口径，不动恢复语义）；
- 未做真机/真凭据实测：判据面是内存存储 + 脚本化模型；PG 形态由 CI 的 integration 作业覆盖。
Refs #130

- 文档(changelog)：预写 v0.14.2 待发版段（等待归属/流式归并/失败口径/输出收集面）

v0.14.1 之后的 4 个巡检修复提交，按家族工具 gen_changelogs.py 生成 v0.14.2 段：
- #126 cluster: 等待起点按投递顺序排队——同会话并发投递不再拿到别人的结果；
- #129 bridge/llmchat: 流式工具片段的 index 按调用身份分配——指针 map 是死逻辑；
- #130 agentloop: 模型失败路径 res.Status 落 failed——与输出契约失败路径同一口径；
- #131 containerbackend: 输出收集面三缺陷——k8s 帧长闸 / 超时输出回收 / 会话面无界声明。
CHANGELOG.md 按仓内既有做法只做**插入**（生成器产出的新段落在最前，既有段落与
手写补充一字未动）；site 的 releases 页与 llms.txt 按生成器同步。
CHANGELOG 覆盖检查（gen_changelogs.py --check）与 site 生成页检查、链接门禁、
站点构建均本地跑通。


## [v0.14.1] — 2026-12-08

### 修复(agentloop)：恢复路径接上预算闸——被额度拒绝的调用不得在恢复时施加（#119）

挂 Journal 时，**恢复路径整条链没有预算检查**：上一轮被预算明确拒绝的工具调用，在下一次 Run 里被照常施加。issue #119。
现状：
- agentloop/loop.go journalPlan 在 forced 判定之前执行 ⇒ 预算即将拒绝的调用已落账 planned；
- agentloop/journal.go resumePending → resumeOne → executeCall：整条恢复链无任何 roundguard.CheckRounds/CheckToolCalls/CheckTool，直接 Tools.Execute。
⇒ 预算/额度这道「安全与成本闸」在「崩溃/超时恢复」路径上静默失效：策略明确拒绝的副作用照常发生（宿主拿 MaxToolCalls 做高危工具限额时是护栏失效；只做成本控制时是静默超支）。与 #61（幂等键漂移）同类的「形态切换悄悄降级安全语义」病灶。
改动：
- agentloop/journal.go resumeOne 的 ActionExecute 分支：执行前补内核额度判据 roundguard.CheckToolCalls / CheckTool（判据归 kernel roundguard，本仓只把判据接上，不另写额度逻辑）；
- 不允许 ⇒ 新增 closeBudgetRefused：把「预算已拒绝、确定未施加」如实回喂给模型（与 none 分支同款思路）+ 账目收口成终态（rejected = 确定未施加 ⇒ 恢复路径不得再施加它）；
- record / reconcile 分支（回填 / 对账，不施加新副作用）不受影响，无需检查。
与 #118 的关系：#118 的收口改动已经让「上一轮被额度拒绝 ⇒ 恢复时照常施加」这条最直接的形态不再成立；本 PR 补的是恢复路径自身的闸——崩在「落账之后、额度判定之前」的调用（planned），恢复时必须重新过闸。
验证：
- 新增两条回归用例（agentloop/loop_journal_test.go）：TestJournalResumeRespectsBudgetToolCalls（总额度只够一次 ⇒ 恢复时第二条不施加、账目收口成 rejected、模型看到「未施加」回填）、TestJournalResumeRespectsBudgetPerTool（单工具额度在恢复路径上同样生效）；
- 反向验证：把闸门短路 ⇒ 两条全红（恢复不得施加额度拒绝的调用（施加次数=2 want=1）＝ issue 描述的「照常施加」）；
- GOWORK=off go build ./... / go vet ./... / go test -race ./... -count=1 全绿（含真 PG 容器）；站点生成页按仓内流程重新生成。
未做：
- 未改额度判据本身（归 kernel roundguard，本仓不发明第二套）；
- 未给恢复路径补 CheckRounds（回合数额度）：本单只接工具额度闸（issue 建议切片 1 的口径），回合数额度在恢复面上的口径需另裁定，未自行扩大范围；
- 未做真机/真凭据实测：判据面是「内存存储 + 内存账本」的仓内用例；PG 形态由 CI 的 integration 作业覆盖（本 PR 不改 PG 面）；
- 未改 reconcile 分支（executing/uncertain）：那条路径问的是「远端做没做」，不是「额度够不够」，不在本单范围。
Refs #119

### 修复(agentloop)：预算收场必须留下可恢复的历史——未答复调用补合成回填（#118）

预算用尽的两条收场路径（forced 收尾轮 / MaxToolCalls 中段截停）带着**未答复**的工具调用 break，把含未答复调用的历史整体落库 ⇒ 下一次同 sessionID 再 Run 时 verifyHistory fail-closed 拒绝 ⇒ 会话永久无法续跑。issue #118。
违反的契约：本包的核心契约是「助手回合与工具结果**一起提交**」——ADR-0004 说得更硬：历史要么完整要么没有这一段，中间态 fail-closed 报错不猜。收场路径没兑现这条不变量（同一判据在审批闸失败路径上早已对齐：那里明确「不提交」，留最后干净快照为恢复点）。
复现原文（修复前）：会话快照历史不完整: assistant 的工具调用缺少结果回填: call_id=call-2 tool=calc session=sess-1
改动：
- agentloop/loop.go 新增 closeBudgetDenied：收场时把本轮未答复的调用补成「已回填」——追加一条「额度闸拒绝、副作用未施加」的工具结果（模型下轮看到真相：这次没做；协议上 tool_call 也必须有配对的 tool_result），并记进 done；
- agentloop/loop.go 两条收场路径接入该收口：forced 收尾轮、stopped 中段截停；
- agentloop/journal.go 新增 journalReject：账本模式下把同一条调用收口成终态（rejected = 确定未施加）——否则它停在 planned，恢复时会被当成「还没执行」而照常施加（issue #119 的形态）。内核转移表里 planned/approved 的唯一终态出口就是 rejected，决策来源写在 Reason 里；
- fail-closed 本身不动：外部篡改仍然是外部篡改，仍判红。
验证：
- 新增三条回归用例（issue 明确说现有测试只测首轮 timed_out，恢复面零覆盖）：TestBudgetForceFinalStillToolingRecoverable（forced 收尾轮）、TestBudgetToolCallsStopRecoverable（MaxToolCalls 中段截停）、TestJournalBudgetDeniedCallClosedAndNotApplied（账本模式：账目收口成 rejected + 恢复时不施加）；
- 反向验证：还原生产代码 ⇒ 三条全红，报错与 issue 复现原文逐字一致；
- GOWORK=off go build ./... / go vet ./... / go test -race ./agentloop/ -count=1 全绿；站点生成页按仓内流程重新生成。
未做：
- 未改 verifyHistory 的放行面（issue 边界：fail-closed 本身不动）——判据没有弱化；
- 未做「未答复调用是否该让模型重试」的产品裁定：本次只把「没执行」如实回喂（issue 建议切片 2），模型如何改道由宿主与模型决定；
- 未做真机/真凭据实测：判据面是「内存存储 + 内存账本」的仓内用例；PG 形态由 CI 的 integration 作业覆盖（本 PR 不改 PG 面）；
- 账本状态名沿用内核词表 rejected（未新增状态、未改内核契约）——决策来源写在 Reason 里，不靠状态名区分。
Refs #118

### 修复(cluster/machine)：在途计数增减对称——一次 panic 不再让执行机永久假满载（#124）

在途计数（inflight）的增减不对称，导致一次 panic 就能让执行机永久假满载。issue #124。
- cluster/machine.go RemoteExecutor.pullLoop：把 e.inflight.Add(-1) 从「runClaimedTask 返回后」挪进闭包的 defer——「-1」与「+1」同生共死，panic 也要还账。
- 语义变更：无。panic 传播口径不改（仍由外层 async.GoSafe 收敛），本单只修计数对称性。
影响链（同一个根因）：心跳负载自报虚报；matchTask 槽位判零 ⇒ 该执行机接不到「要槽位」的任务 ⇒ 一次 panic = 永久假满载；反复触发可把执行机彻底哑掉，且外部无任何信号。
验证：
- 新增 cluster/pg_machine_test.go 的 TestRemoteExecutorInflightSymmetryAfterPanic（真 PostgreSQL）：宿主工具执行体 panic ⇒ 断言 inflight 回到 0 + 执行机仍能接下一单；
- 本机一次性 PG 容器跑 go test -race ./cluster/ -count=1 全绿；全仓 go test -race ./... 全绿；
- 反向验证：把 Add(-1) 改回裸调用 ⇒ 用例转红（一次 panic 后在途计数永久虚高：got=1 want=0），改回 defer 形态 ⇒ 转绿；
- panic 传播路径实证（测试日志里的栈）：handler panic → pipeline.Execute → agentloop.drive → cluster.runClaimedTask（worker.go:441）→ pullLoop（machine.go:474）→ async.guarded 收编——与 issue 描述的传播链逐段对上。
未做：
- 未改 panic 传播口径（执行槽退场后的接管语义不在本单范围，issue 边界已声明）；
- 未做真机/跨副本环境实测：判据面是「真 PostgreSQL + 本机执行机」；跨机器网络分区下的接管语义需真机环境，本单未覆盖；
- 本地 PG 用一次性容器（127.0.0.1:15433），未改动工作区其它项目在用的数据库；CI 的 integration 作业用真 PG service 复跑同一批用例。
Refs #124

### 修复(cluster)：3 处裸 goroutine 改走 async.GoSafe（#123）

裸 goroutine 违反本仓门禁（AGENTS.md：goroutine 走 oekit/concurrency/async.GoSafe，不裸 go func）。issue #123 审计出 3 处漏网。
- cluster/machine.go RemoteExecutor.Start 心跳循环：裸 go func → async.GoSafe。
  心跳里有真实 DB 调用（租约续期 + 负载自报），裸 goroutine 下一次 panic
  直接杀进程，与心跳的设计语义「心跳失败不中断执行，TTL 到点判离线」直接
  矛盾。GoSafe 把 panic 收编上报（观测面留痕），心跳随之退出 ⇒ 不再续期 ⇒
  TTL 到点判离线：仍是「身份事实回归 DB 时钟裁决」，不伪造在线。
- cluster/machine.go RemoteExecutor.CloseGraceful 排空等待：同上（只做
  wg.Wait+close，包裹零成本）。
- cluster/cluster.go Cluster.CloseGraceful 排空等待：同上。
- 新增 cluster/goroutine_gate_test.go：仓级门禁自证（go/ast 判据，扫整仓
  生产代码，任何 go 语句即红；测试代码不判）。
验证：
- GOWORK=off go build ./... 绿；GOWORK=off go vet ./cluster/ 绿；
- GOWORK=off go test -race ./cluster/ -run TestNoBareGoroutine → PASS；
- 反向验证：把心跳改回裸 go func ⇒ 门禁用例转红（machine.go:371 生产代码
  出现裸 goroutine），改回 async.GoSafe ⇒ 转绿；
- 穷举复核：改完后整仓生产代码（主模块 + 嵌套模块 bridge/、artifactstore/s3/）
  零裸 goroutine。
未做：
- 真 PG 集成面（cluster 的 PG 用例需 GAK_PGREF_DSN）本地以一次性 PG 容器
  跑过既有 cluster 用例，但本次改动不涉及其行为；真 PG 的 integration 作业
  由 CI 跑（本次 PR 的 integration 作业全绿）。
- 语义变更：无（纪律对齐切片）。panic 传播口径未改，仍由 async.GoSafe 收编
  上报；心跳若因此退出，走既有 TTL 判离线路径，不新增任何伪造状态。
Refs #123

- 杂务(deps)：依赖地板追到最新——github.com/oekit/pkg v0.73.0

| 依赖 | 现地板 | 抬到 |
|---|---|---|
| `github.com/oekit/concurrency` | `v0.43.2` | `v0.44.0` |
| `github.com/oekit/pkg` | `v0.71.0` | `v0.73.0` |
| `github.com/yi-nology/goagent-kernel` | `v0.85.0` | `v0.86.0` |
## 为什么
矩阵的**发版时刻地板时效**门禁（`verify_tag_floor --ref HEAD`）要求：各仓 HEAD
（= 下次发版会发出去的内容）的依赖地板，相对那一刻的依赖最新版本，不能已落后。
oekit 基座与矩阵模块都在高频发版 ⇒ 地板是**跑步机**，落后一格就会判红。
## 站点生成物同步
地板一抬 ⇒ 站点页里的依赖版本立刻过期 ⇒ 本仓 CI 的「站点构建」job 必红。
⇒ 本 PR 把生成物与 go.mod **同一次提交**：
- `site/data/pitfalls.json` 的 `kernelFloor`：`v0.85.0` → `v0.86.0`
  （该字段与 go.mod 的 kernel 依赖版本对账，对不上即判红——生成器硬门禁）；
- 重跑 `site/scripts/gen_reference_pages.mjs` 重生成 `site/src/reference/{packages,pitfalls}.md`
  与 `site/src/.vuepress/public/llms.txt`。
## 兼容性实测
提交前跑完 `go build` / `go vet` / `go test -race -count=1 ./...`（全绿）与
`go mod tidy -diff`（无漂移）⇒ 改动**只影响依赖版本**，零行为差异。
只改 `go.mod` / `go.sum` / 站点生成物 ⇒ 不需要 CHANGELOG 条目。
关联问题单：oagentkit/matrix-tools#315。


- 文档(changelog)：预写 v0.14.1 待发版段（预算收场/恢复闸/goroutine 门禁/在途计数）

v0.14.0 之后的 4 个修复提交，按家族工具 gen_changelogs.py 生成 v0.14.1 段：
- #123 cluster: 3 处裸 goroutine 改走 async.GoSafe（心跳 panic 不再杀进程）；
- #124 cluster/machine: 在途计数增减对称（一次 panic 不再让执行机永久假满载）；
- #118 agentloop: 预算收场必须留下可恢复的历史（未答复调用补合成回填）；
- #119 agentloop: 恢复路径接上预算闸（被额度拒绝的调用不得在恢复时施加）。
CHANGELOG.md 按仓内既有做法只做**插入**（生成器产出的新段落在最前，既有
段落与手写补充一字未动）；site 的 releases 页与 llms.txt 按生成器同步。
CHANGELOG 覆盖检查（gen_changelogs.py --check）与 site 生成页检查、链接
门禁、站点构建均本地跑通。


## [v0.14.0] — 2026-12-07

### 新增(externalharness)：Runner 接缝与容器执行后端（#79）

Executor 抽出 Runner 执行后端接缝（默认本机 procx）；新增
externalharness/container：把 Adapter argv 跑进 containerbackend 驻留环境，
超时/取消/截断仍按进程事实覆盖。镜像/挂载/预算由宿主 Spec 工厂给；
ExecutionID 为空时按委派身份派生合法标签；Env 白名单从宿主环境解析。
新增 Codex 真实二进制健康用例（无二进制显式 skip）。
验证：go test ./... -count=1；externalharness/... -race；make check；
site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #79

### 新增(externalharness)：多执行体示例 + 接入指南与兼容矩阵（#79）

补 #79 的宿主接入面与多引擎证据：
- examples/external-harness：sh 与 python3 两个独立进程执行体，走同一
  Adapter/Executor 契约完成同一结构化任务；离线、无模型调用，已接入 CI
  五形态样例循环
- TestTwoExternalExecutorsSameTask：两条真子进程路径产出相同结构化结论
  （三轴 completed/full/known）
- docs/EXTERNAL-HARNESS.md：接入形态、Adapter 四条判据、版本兼容矩阵
  （CLI/Codex 0.174.0 已验；Claude Code/OpenCode 明确阻塞）、宿主接线清单、
  #79 验收证据映射与剩余基础设施阻塞
- README 包表外链
验证：make check 全绿；externalharness -race 通过；示例本地跑通；
site 生成页与 CHANGELOG 检查通过。
Refs #79

### 新增(externalharness)：可选 Token 用量解析与事件透出（#79）

新增 UsageReporter 可选面：Adapter 从输出解析 Prompt/Completion/Total
Token；Executor 在 Finished 事件带 Usage/UsageReported；没有数值时
unknown（不补零）。Codex 实现从 JSONL usage/token_usage 解析。
trace.FromHarnessEvent 在调用方未给数值时优先用 Event 的 UsageReported，
把外部执行用量接进九问/成本读面。
验证：go test ./... -count=1；externalharness/trace -race；make check；
site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #79

### 新增(workflow)：人工闸工作区策略接缝（#84）

补 #84「挂起期间工作区保留/重建策略可配置（与 R-03 联调）」：
- workflow.Config.GateWorkspace（可选）：Suspend 在挂起快照提交后调用，
  Reattach 在决策落地前调用（Resume / ReturnTo）
- 宿主可用 runtime workspace.Manager 按作用域策略实现：挂起期 Snapshot/
  Destroy 或保留、恢复时 Prepare/Attach 并校验代次
- 失败语义：Suspend 失败可见（快照仍 waiting_approval，工作区未被成功
  释放时可重试）；Reattach 失败则决策不落、同一令牌可重试；nil 零行为变化
- 文档：workflow 包文档 + README 包表 + site 生成页同步
验证：make check 全绿；workflow -race 通过；CHANGELOG 检查通过。
Refs #84

### 新增(trace)：外部 Harness 事件映射（#87）

trace.FromHarnessEvent 把 externalharness 的 Finished 事件映射成统一
ExecutionResult：RunID=Execution、Executor/Machine、状态、耗时、错误、产物。
usage 数由宿主提供；不知道数值时 usageReported=false ⇒ UnknownExecutions，
不补零。基础设施故障（Event.Err）按 failed 收口。
Refs #87

### 新增(cluster)：Journal 接管闸与 DeltaBridge 增量补读（#86 宿主侧）

补齐 #86 宿主侧参考接线：
- JournalTakeoverGate：工具调用账本有未收口条目（planned/approved/
  executing/applied/uncertain）就不接管；账本读失败 fail-closed。可直接
  装进 ReconcileTakeover，也可与 sideeffect/handoff 组合。
- DeltaBridge：执行机 DeltaSink 写共享 PG 事件面（复用
  agentloop.EventContentDelta），控制面 Read(cursor) 补读并推进游标；
  非增量事件只推进游标；写入失败走 WithDeltaError。
- 严格派发边界写明：拉取式可行集匹配保证只有匹配机器接单；指定机器执行
  需任务所有权/派发协议，不伪装成推送式。
- 测试：Journal 状态矩阵/fail-closed（无 PG）；DeltaBridge 真 PG 写读/
  游标/非增量跳过。
验证：go test ./... -count=1；cluster -race；真 PG cluster 全绿；
make check；site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #86

### 新增(externalharness)：执行生命周期事件与身份（#79）

Executor 增加 Observer 回调：external_harness_started/finished，携带
Execution/Attempt、Adapter ID、Machine、ExternalSession、Receipt/Result、
StartedAt/EndedAt、Err。WithObserver/WithMachine 装配项。
- 回调面不是 eventbus 词表：宿主可映射到 Trace execution_result；
  Usage 数由宿主另给（delegate.Result 只声明 UsageReporting）
- 基础设施故障走 Event.Err；Result 自身失败走 Result.Lifecycle，两层不混
- 开始事件在进程托管前、收口事件覆盖成功/失败/超时/取消/基础设施故障
- 测试：completed/cancelled/infra failure 三态事件
验证：go test ./... -count=1；externalharness -race；make check；
site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #79

### 新增(pgstore)：可行集内加权公平选择（#86）

MachineStore.SelectFair：先用 kernel runner.Match 建可行集，再在可行集内用
scheduling.FairPicker 选 served/weight 最小者（平局按 ID 字典序）。
FairPick 返回 Picker 供调用方在实际派发后 Record；Weights/Served 的持久化
归宿主（多副本需共享同一份计数）。Select 仍是确定性可行选择，本方法只是
公平加层，不另写匹配判据。
测试：欠账最小/Record 后平局字典序/无可行候选（真 PG）。
Refs #86

### 新增(cluster)：配额回收周期循环（#86）

RunQuotaSweeper 周期调用 QuotaStore.SweepExpired；Cluster/Remote 的
Start 在 Quota 非 nil 时内置（默认 30s，QuotaSweepInterval 可配），随
Close 的 ctx 退出；错误走 OnQuotaError，不停后续扫描。回收判据仍在
QuotaStore（到期 + 任务租约 oracle），本包只给节拍。
测试：周期调用/ctx 退出/错误回调继续扫描/nil no-op（无 PG）。
Refs #86

### 新增(cluster)：执行前配额预占与释放（#86 第二切片）

把 kernel scheduling.QuotaStore 接到任务执行路径：
- Cluster.Config / RemoteConfig 增加 Quota/QuotaResource/QuotaAmount/QuotaTTL
- runClaimedTask 在认领后、执行前 ReserveLease（Resource/Amount/TaskID/
  Owner/TTL）；余额不足 ⇒ 归还任务、不执行（不超卖）
- 收场统一 defer Release（凭 Token）；崩溃/失联由 TTL + 宿主 SweepExpired
- 配额账本跨副本共享（MemQuotaStore 仅单进程/测试）；FairPicker 加权公平
  与自动 Reconciler 仍归宿主（ADR-0019 后续段写明）
- 测试：额度=1 时两个并发任务峰值并发恰为 1（真 PG）
验证：go test ./... -count=1；cluster/pgstore -race；真 PG 两套全绿；
make check；site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #86
* feat(pgstore): 任务租约判定面供配额回收（#86）
BoardStore.TaskLeaseAlive 实现 kernel scheduling.TaskLeaseOracle：
任务存在/非终态/claimed/租约未过期；时间源与租约铸造同一时钟（可注入）。
宿主把它交给支持回收的 QuotaStore（WithQuotaLeaseOracle），在自建
Reconciler 里调 SweepExpired；本包不启后台循环。
测试：open/claimed/过期/终态四态 + 接管代次递增（真 PG）。
Refs #86

### 新增(cluster)：执行机类型化能力匹配与失联接管对账闸（#86 第一切片）

把 K-05 runner.Descriptor/Match/Select 接到执行机登记面与拉取式认领：
- pgstore：MachineInfo/Machine 增加 Descriptor（JSONB 列 + 旧表幂等迁移）；
  注册校验 ID 与执行机身份一致；新增 MachineStore.Select（在线且有声明
  的机器上 runner.Select；Slots=max_conc-inflight，CPU/Memory 用声明容量）
- cluster/remote：RemoteConfig.Descriptor + Requirements(task) 拉取式匹配；
  认领前 runner.Match 不匹配即跳过（fail-closed，任务留给能接的机器）
- 失联接管：Cluster/RemoteConfig.ReconcileTakeover 对账闸，过期租约任务
  false/error 不接管；对账本体仍归 sideeffect/handoff/adjudicate
- 测试：PG 真库 Select 能力/隔离/区域/工作区/离线/ID 校验；双执行机能力
  匹配 E2E（任务只被匹配机器领走）；失联接管闸 E2E
- ADR-0019 记录边界：taskboard 不变、quota/FairPicker 记账仍归宿主、
  拉取式不伪装严格放置
验证：go test ./... -count=1；pgstore/cluster -race；真 PG 两套全绿；
make check；site 生成页 --check + 链接 + build；api-lifecycle 校验绿。
Refs #86

### 新增(trace)：跨执行模型身份、产物/审批/成本与九问读面（#87）

补齐 #87 剩余缺口：执行体/执行机身份、产物/审批/交接/成本投影、
外部执行用量 unknown 轴、九问 Answer 与成本维度归因。
- agentloop/workflow：事件载荷增加 executor/machine/selection_reason；
  Runtime/SessionOptions/Cluster/Remote 透传（cluster 每槽执行身份与
  任务板认领身份分离）；workflow 步骤级 executor 优先、引擎级回落
- trace：RunTrace/StepTrace/AttemptTrace 带执行身份；新增 Artifacts/
  Approvals/Handoffs/Costs、ExecutionResult（外部执行结果，FromDelegate
  映射 delegate 生命周期）、CostPayload、HandoffEvent
- 用量三态扩展：外部执行结果 usage_reported=false 记 UnknownExecutions，
  聚合不补零；UsageSummary.Complete 同时要求轮次与执行都可知
- 九问：Collector.Answer（谁/在哪/为何选/用量/产物/接管/审批绑定/失败/
  可恢复）+ CostBy（executor/attempt/step 保留维度）
- artifactstore.EventType 常量（artifact_registered）；ADR-0011 追加
  「执行身份进载荷、执行权仍在 taskboard」的边界
- 测试：原生 Loop/Workflow/外部执行三模型同一 Answer；产物/审批/交接/
  成本投影；delegate 映射；unknown vs 已上报；Runtime 身份真实消费
验证：go test ./... -count=1；trace/agentloop/workflow/runtime/cluster -race；
真 PG cluster 全绿；make check；site 生成页 --check + 链接 + build；
api-lifecycle 校验绿。
Refs #87

### 新增(workflow)：重跑按产物摘要判失效（K-03 / #579）

在 workflow 重跑路径接入 kernel sop.Invalidate，补 K-03 的 Runtime 真实消费。
- ArtifactBinder（可选宿主接缝）：Records 返回各步骤实际消费/产出的
  sop.StepRecord，CurrentRefs 返回各节点当前权威产出引用；nil = 旧行为不变
- Engine.Stale：把 runtime 状态投影成 sop.RunState，调 sop.Invalidate 判失效；
  上游产物被覆盖 ⇒ 该步与下游失效，未受影响的并行分支保留；无记录默认
  fail-closed（无法判定就重跑，不静默放行）
- Rerun：配置 binder 时先判失效，失效节点并入重开集；读取/判定失败 fail-closed
- 既有 Reopen/Rerun 显式语义、BuildPlan 依赖级联、快照格式零破坏
- 文档：workflow 包文档 + README 包表 + site 生成页同步
验证：make check 全绿（vet/test/deps/site）；workflow -race 通过；
matrix-tools CHANGELOG 检查通过。
Refs #579

### 新增(profile)：Agent Execution Profile 契约与装配（#85）

把四套配置面里可声明的那部分收成版本化 Profile：执行体/工作区/权限/凭证
引用/预算/输出契约/能力要求；Model/Tools/Observer 等函数值仍由宿主注入。
- profile 包：严格 JSON（未知字段/版本/缺必填拒收）、工作区/权限一致性、
  worktree 路径自检、凭证只引用、K-05 runner.Match 能力匹配（拒绝原因原样带回）
- Settings：roundguard 预算 + 宿主执行的 MaxDuration/MaxTokens + 凭证环境 +
  输出校验器 + 工作区/权限声明；一份 Settings 喂 Runtime/SessionOptions/
  Cluster/Remote
- agentloop Config.OutputValidator：终答不合规按 failed 收场（Final 不当作
  succeeded），runtime/cluster/remote/SessionOptions 均可装配
- 测试：严格解析/校验矩阵、缺能力/隔离不足拒绝原因、凭证不泄露、输出校验、
  四形态同 Settings + Runtime 真实消费（不合规输出 failed）
验证：go test ./... -count=1；profile/agentloop/runtime/cluster -race；
真 PG cluster 全绿；make check；site 生成页 --check + 链接 + build；
api-lifecycle 校验绿。
Refs #85

### 新增(control)：会话控制面与安全点收敛（#81）

把 kernel controlplane（K-02）接到 Runtime：Pause/Resume/Cancel/Steer/Queue
统一入口、能力协商、双条件 CAS 单赢家、会话队列、安全点消费与重启恢复。
- control 包：Command/Decide 消费 + Store 契约 + MemStore/FileStore；
  State.Version 管并发、Epoch 管 ExpectedGeneration；接受指令 Epoch+1，
  被拒/重复不前进——并发指令只有一个控制效果
- agentloop：Config.Control{Poll,Ack}；外层循环顶部（已提交快照边界）消费；
  Cancel > Pause > Steer/Queue；Pause 提交 running 安全点 + control_paused
  标记，Resume 不追加用户消息；Steer/Queue 用快照 control_consumed 保恰一次
- Cancel 封口：活动运行下一安全点提交 cancelled；新 Run/preflight 直接
  cancelled；挂起审批上的迟到 Approve 不再施加副作用
- runtime.Session：Submit/ControlState/Queue/Pause/Cancel/Steer/Enqueue/
  Resume/Continue；Controller 未装配时 ErrNotConfigured
- cluster/remote：Config.Control 透传；暂停结果走 publishSuspended（归还
  任务不 Finish）；暂停会话不空转重领；重新认领按快照标记走 Loop.Resume
- 测试：能力 fail-closed/并发单赢家/队列编辑排序/FileStore 重启；
  暂停恢复/取消封口/Steer+Ack 丢失恰一次；跨 Runtime+Controller 重启；
  真 PG 集群暂停不完成、不空转、Resume 不重复追加标题
验证：go test ./... -count=1；control/agentloop/runtime/cluster -race；
真 PG cluster 全绿；make check；site 生成页 --check + 链接 + build；
api-lifecycle 校验绿。
Refs #81

### 新增(workspace)：工作空间生命周期装配与多副本归属（#82）

在 containerbackend 会话驻留面之上装配 Workspace 资源：五类作用域、环境指纹复用、
Prepare/Attach/Snapshot/Destroy/GC 生命周期、共享只读写拒绝、隔离可写冲突拒绝、
凭证引用解析、kernel artifact 快照修订、多副本「存储版本 + 记录代次」CAS 与租约。
- 共享只读：可写区必须为空且挂载全部只读；声明面 CheckWrite fail-closed
- 隔离可写：可写区非空，跨活动工作区用 kernel worktree 判重叠
- Prepare 幂等按环境指纹；换镜像/挂载/凭证引用返回 ErrSpecConflict
- Attach 校验 Owner + Generation（0 一律拒）；租约/复用策略决定接管
- Destroy 先销毁后端对象再落墓碑；失败不静默，GC 可见可重试
- Snapshot 产出 kernel artifact.Manifest + 递增 WorkspaceRevision；
  条目可逐条登记进 R-04 Artifact Store（localfs 联调用例）
- 能力问询复用 kernel EgressEnforcer/Capable 与 ErrSilent/ErrNotSatisfied
- 凭证解析值不落记录/错误文案；测试覆盖不落库与不泄露
验证：go test ./... -count=1 全绿；workspace -race；make check；
site 生成页 --check + 链接门禁 + VuePress build；api-lifecycle 校验绿。
Refs #82
* docs(site): 同步 workspace 生成页事实
workspace 测试与包文档落盘后重跑 gen:reference：包行数与 llms.txt 随仓库事实更新。

### 新增(workflow)：消费 kernel sop 版本身份（K-01 真实消费）

- kernel 依赖抬到 v0.85.0
- Graph 投影为 sop.Version：Config.DefinitionID/VersionID（空 = 内容寻址自动派生）
- 运行快照绑定 definition_id/version_id/version_digest；换图或同名内容变化 ⇒ sop.ErrVersionMismatch，在跑实例按原版本恢复；旧快照首次续跑补绑
- Engine.VersionRef / RunStatus 暴露版本身份；测试覆盖同图续跑、换图拒绝、显式 VersionID 内容变化拒绝、旧快照补绑
- README/workflow 包文档同步；pitfalls kernelFloor v0.85.0

### 新增(trace)：Step→Attempt 层级 + Usage 已知/未知两轴（#87）

- UsageSummary：已上报合计 + 已上报/未上报轮次；未上报不再补零，Usage 兼容为已知合计
- Trace 增加 Step→Attempt 投影（workflow.* 事件）：kind / executor / 人工闸令牌 / 被审批输入摘要 / 尝试失败原因
- workflow.Node 增加 Executor 标识并随 step_started 事件投影
- ADR-0011 补后续；README/api-lifecycle 同步

### 新增(workflow)：定步执行器 + Human Gate/集群审批恢复（#80 #84）

- 新增 workflow 包：Graph/Node、并行/条件/子流程/人工闸、checkpoint.BuildPlan 续跑、StoreCAS 陈旧拒绝、显式 Reopen/Rerun
- Gate：输入摘要绑定（kernel artifact.Digest）、Timeout→expired、ReturnTo 级联；子流程闸转发
- cluster：waiting_approval 不再 Finish（waiting 事件 + 归还任务 + 认领过滤）；Cluster.Approve/Pending；并发审批单赢家
- kernel 依赖抬到 v0.82.0；examples/workflow 升级真实执行器；ADR-0014/0015
- README/api-lifecycle/site 登记面同步

### 修复(api-lifecycle)：登记 examples/external-harness（新增示例包必须显式定级）

- e72e292

- 文档(changelog)：预写 v0.14.0 待发版段（控制面/Profile/Trace/Workspace/配额/多执行体）

- 测试(containerbackend)：Docker 真引擎隔离实测（#79）

补 #79 的「Docker 或 K8s 隔离实测」：
- TestDockerRealIsolation：真 Docker 引擎执行 network=none 作业，
  断言成功输出且 /sys/class/net 无 eth0（隔离面兑现）
- 环境入口：GAK_DOCKER_E2E_IMAGE（ENTRYPOINT=/bin/sh 的本地镜像）+
  GAK_DOCKER_E2E_ENDPOINT（Docker Desktop socket）；未设置显式 skip，
  不伪造实测结论
- docs/EXTERNAL-HARNESS.md 证据表更新为「Docker 真引擎已实测，
  K8s 真集群用例存在但本机无 kind/镜像仓库」
本机实测：GAK_DOCKER_E2E_IMAGE=gak-probe:local \
GAK_DOCKER_E2E_ENDPOINT=unix://$HOME/.docker/run/docker.sock \
go test ./containerbackend -run TestDockerRealIsolation -v → PASS
验证：make check 全绿；site 生成页检查通过。
Refs #79

- 测试(control)：RerunFrom 的 control→workflow 装配 e2e（#578）

补 K-02 最后一项验收的宿主装配证据：
- control 声明支持面 → 提交 RerunFrom → accepted 并持久化；
- 重新打开 FileStore（进程重启）后 State.Commands 仍可读到已接受指令；
- 宿主按指令的 Target 调 workflow.Rerun，从指定步骤重跑整条下游。
control 包刻意不驱动流程执行（ADR-0017）；本用例展示宿主如何把「已接受
的指令」接到 workflow 的显式重跑面，不改生产语义。
验证：make check 全绿；control -race 通过；site 生成页同步。
Refs #578


## [v0.13.0] — 2026-12-06

### 新增(artifactstore/s3)：对象存储适配器 + minio 真服务验收（R-04 / #83）

- artifactstore/s3（嵌套模块）：AWS SDK 边只在模块内，主 module 的
  「零对象存储 SDK」声明面不变；blob 内容寻址 + meta 条件创建
  （If-None-Match: *），412 后读既有登记裁决不可变
  （异摘要 ErrImmutable / 同摘要不同登记 ErrMetadataConflict）
- 同一份 artifactstoretest 契约套件在真 minio 上跑第二遍（14 场景全绿）
- make artifact-s3-e2e：本机起 minio server → 跑契约 → 拆；缺 minio 明确报错
- CI 新增 artifact-s3 作业（嵌套模块 build/vet/单测，防腐化）
- README 包表 / api-lifecycle 登记
验证：go build/vet/test、artifact-s3-e2e（真 minio）、site 生成页同步。
Refs #83

## [v0.12.0] — 2026-12-06

### 新增(artifactstore)：产物存储 SPI + 本地适配器（R-04 / #83）

与 kernel artifact（K-04）契约对齐，Runtime 第一次有可寻址、可校验、可反查
血缘的产物存储面；契约类型全部复用 kernel，不另起一套字段名。
- artifactstore.Store SPI：Put/Get/Stat/List/Lineage/Derived；
  不可变引用（同 ID 异内容 ErrImmutable）、读前摘要校验
  （artifact.ErrDigestMismatch）、陈旧引用拒收（artifact.ErrStaleRef）、
  同内容不同登记 ErrMetadataConflict；血缘双向查询（产物→输入、输入→下游）
- artifactstore/localfs：本地文件系统参考适配器——临时目录 + 原子改名定胜负；
  目录名由 ID 的 sha256 派生（ID 本身不进路径，无路径逃逸）
- artifactstore/artifactstoretest：适配器共享契约套件（14 场景，含并发同内容
  幂等 / 并发异内容单赢家 / 篡改内容拒收），硬失败不跳过；Corrupt 钩子让
  「读前校验」有可观测差异
- kernel 地板 v0.81.1 → v0.82.0（artifact 契约）；README 包表 / api-lifecycle /
  CHANGELOG v0.12.0 / site 生成页同步
验证：make check（vet/test/deps）全绿；artifactstore -race 通过；
gen_reference_pages --check 通过。
Refs #83

### 新增(externalharness)：通用 CLI Adapter + Codex Adapter（Refs #79）

- CLIConfig / CLIAdapter：版本与健康探测（procx 进程组 + 超时 + 环境白名单）、
  能力与续跑声明、Build/Parse 注入；配置自校验（缺 ID/Binary/VersionArgs/
  Build/Parse/Offer 名/非法续跑声明即拒）
- NewCodex：`codex exec --json` 协议适配——JSONL 事件解析（agent_message /
  thread.started / usage / error）、`--output-schema` 后强制最终消息是合法
  JSON、`exec resume <session>` 续跑（宿主通过 Constraints 的
  external_session= 传入）、版本 `codex --version`；不 import Codex SDK
- 测试：通用 CLI 用测试二进制当假 CLI（跨平台）；Codex 的 argv/解析/错误
  路径用合成 JSONL；真实 codex 二进制做健康/版本探测（未安装时显式 skip，
  不发起模型调用）
- CHANGELOG：新增 v0.12.0 待发版段；补齐 v0.11.0 段缺失条目（生成器对账）
- site 生成页同步（releases.md / packages.md / llms.txt）
验证：go test ./externalharness、-race、make check（vet/test/deps）、
site --check、matrix-tools gen_changelogs --check 全绿。
Claude Code / OpenCode 的真实二进制与协议适配未验证，不提供纸面支持；按 #79
后续切片推进。
Refs #79

## [v0.11.0] — 2026-12-06

### 新增(externalharness)：消费 kernel v0.81.1——超时/取消改报 partial（Refs #79）

kernel v0.81.1 把 Completeness 与 Lifecycle 正交：completed / timeout /
cancelled / failed 均可 partial（带缺失面）。runtime 的进程事实归并此前按
v0.81.0 保守写成 timeout/cancel → full；升到 v0.81.1 后共享套件当场判红
（实跑复现 TestExecutorConformance*/timeout_result）。
- applyProcessFacts / synthesize：timeout / cancelled → partial + 缺失面
  （超时/取消前的请求范围未完成；Adapter 已给出的 Missing 保留不覆盖）
- executor_test：超时/取消断言改为 partial + 缺失面
- go.mod / go.sum：github.com/yi-nology/goagent-kernel v0.81.0 → v0.81.1
  （公开版本，无 replace）
- site/data/pitfalls.json kernelFloor 与生成页同步
验证：
- delegatetest.Run 8 场景真跑通过（含新的 timeout + partial 断言）
- externalharness -race 绿；make check（vet/test/deps）通过
- node site/scripts/gen_reference_pages.mjs --check 通过
Refs #79；kernel #575（runtime 真实消费验证）

### 新增(externalharness)：外部 Harness 执行装配面（kernel delegate.Executor，Refs #79）

- 新包 externalharness：Adapter 协议面（命令构造 / 输出解析 / 能力与续跑声明）+
  Executor（procx 进程组托管、环境白名单、超时/取消、stdout 截断事实、
  结果三轴校验）；不进入 agentloop（ADR-0010：两执行模型分立）。
- 进程事实覆盖解析结果：timeout/cancelled 不得冒充完成；completed+截断
  强制 partial+missing；能力缺失在入口重校验且零执行。
- 接 kernel delegate/delegatetest：Run 8 场景（含 failed / partial /
  timeout / no_usage）+ 可恢复与不可恢复两类参考执行体；另有取消、
  截断、解析失败、Adapter 结果不自洽的负向用例。
- 依赖：goagent-kernel v0.80.0 → v0.81.0（外部 Harness 契约首版）。
- 登记：api-lifecycle / README 包表 / pitfalls kernelFloor + site 生成物。
验证：make check 全绿（vet/test/deps）；externalharness -race 绿、覆盖 85.9%。
Refs #79

### 新增(backend)：Session 分立生命周期面——Create/Exec/Destroy 会话驻留（#66）

一步式 Exec（作业即容器、跑完即销毁）之外补**可选会话驻留面**：交互式
命令序列（shell 会话、工作目录/已安装依赖/per-run 私有 home 状态）随驻留
环境跨调用延续，与一步式完全并存、零破坏，不改变既有判据语义。
契约（session.go，单列 Experimental since v0.11.0）：
- SessionBackend/Session/SessionSpec/SessionCall 可选面（类型断言问询，
  与内核 EgressEnforcer/Capable 同一形状）；判据面不进内核——一步式契约
  保持不动，驻留面在参考实现侧演进，宿主抄实现不背新兼容面；
- 两层失败判据与 backend.Result 逐字同源；词表校验复用 backend.Job.Validate
  （调用级 Args 必填、调用级 MaxMemory 响亮拒绝——驻留形态调用级兜内存不存在）；
- ExecutionID 幂等对账复用现有机制（确定性派生名 sessionStableName 一张表
  两处用 + execution-id 标签核对，命中即复用、对账不了 fail-closed 拒绝）；
- 驻留对象 TTL 沿用 OpenSandbox 沙箱 TTL 形状（缺省 3600s/下限 60s/泄漏
  兜底不是预算），逐调用墙钟是 SessionCall 的独立轴。
三后端各自适配（零第三方依赖纪律不变）：
- Docker（dockersession.go + dockersessionexec.go）：保活容器（Entrypoint
  钉 tail -f /dev/null）+ exec 子资源进同一容器（101 hijack 流 + 8 字节
  帧拆流）；TTL 为进程内 reaper（引擎无原生 TTL——边界如实声明）；
- K8sJob（k8sjobsession.go + k8sjobsessionpod.go + k8sjobsessionexec.go）：
  保活 Pod（安全约束与禁网策略复用作业同表）+ apiserver exec 子资源
  （websocket v4.channel.k8s.io 手写帧编解码，kubectl 同款线上契约，不引
  client-go）；TTL 兑现为 activeDeadlineSeconds（服务端强制）；
- OpenSandbox（opensandboxsession.go）：原生沙箱会话（ensureSandbox 同一条
  对账路；禁网校验在 Create 兑现一次，调用不重跑探测；TTL 即装配的
  WithOpenSandboxTimeout 原形）。
边界如实声明（三面一致）：调用级「至多一次」不承诺（执行通道不承载调用
终态）；墙钟收场为客户端强制（引擎无逐进程中断面，驻留形态不能杀容器），
进程级预算请调用方在 argv 自管。
测试（每后端钉生命周期 happy path + TTL + Destroy 幂等，全部假引擎/假
apiserver/假服务，真实 Docker/K8s 按既有 skip 形态不硬跑）：websocket
执行通道走真 101 升级 + 帧收发（fake 服务端 hijack）；ExecutionID 对账
三态（命中复用/终态重建/标签不符拒绝）；TTL 形状钳形与收场行为；墙钟
双路收场；API 错误通道与 NonZeroExitCode 退出码判据。
Fixes #66

### 新增(cluster)：远程执行机接待缝——注册/心跳/负载自报 + 拉取式派发（#67，Experimental）

控制面与执行机跨网段（执行机不可被寻址、只能出站建连）时，唯一通用形态
是执行机主动拉取；此前 cluster 只有副本进程内 worker，无副本外执行能力
登记与存活面。本改动给出接待缝，与既有进程内 worker 并存零破坏：
机器面（pgstore.MachineStore + pgref_machine 表）：
- 注册/心跳 TTL 判离线：到期时刻与在线判定都由数据库时钟铸造/裁决
  （pglease 同款纪律：时间源必须是数据库，跨节点事实不走本地时钟）；
  身份与 ttl 在触库前 fail-fast；未注册身份的心跳显式报
  ErrMachineNotFound（不静默成功——身份被外部注销后继续「心跳成功」
  会让执行机误以为自己在线）；注销幂等（确保不在）。
- 负载/并发上限自报（与 Backend「如实声明」同源）：上报值与执行侧
  实际上限同源，负载是数出来的在途数不是猜的。
- 边界（issue 第 3 条）：机器归属/分组/配额等业务语义不入框架——
  labels 中性标签位（开放键，框架只搬运不解释）。
拉取式派发（cluster.RemoteExecutor）：
- 执行机凭身份（RemoteConfig.ID 即 taskboard.AgentID）向 DB 认领任务，
  复用 taskboard Board 四原语（Claim/Renew/Release/Complete）——执行
  纪律只写一份：claimReadyTask / runClaimedTask / newExecLoop 从进程内
  worker 提炼为共享路径，Cluster 行为一字不改。
- 结果回传与进程内 worker 同一面（PG 事件面）：控制面照旧 Submit/
  Wait/WaitSince，执行在哪台机器上等待方无感。
- 网络面（长连接、增量推送）本期不做，扩展位在心跳/认领节拍上，
  包文档注明。
测试面（真 PG，GAK_PGREF_DSN 门控，与既有 cluster PG 测试同款形态）：
注册→心跳→TTL 判离线→注销幂等；运行期跨 2 个 TTL 窗口仍在线 +
收尾即时注销；并发上限自报与执行侧同源（2 槽只认领 2 单）+ 在途
负载自报 + owner=机器身份；拉取认领与控制面/taskboard 原语互操作
（含与进程内 worker 并存抢活每单恰一次）。站点生成物追平（包事实
统计变化）。
生命周期: Experimental（cluster 包 v0.9.0 定级基线；新面 v0.11.0 起）。

### 修复(readme)：把「零第三方依赖」声明限定到容器后端三份实现

矩阵侧 verify_repo_dep_claims.py 判红：README.md 声明「零第三方依赖」，
但本仓 go.mod 的 require 段里有 17 条第三方依赖。
定性（取数时刻 2026-12-06 06:50 CST）：
  · **既有红**，非本轮引入——地板 PR #71 合入前（d3932be）的 require 段同样 17 条
    第三方依赖、README 同一句声明；此前 job 在更早的幽灵包那步就退出，
    从没跑到这一支。
  · 声明本身**为真**，但归属不清：它的主语是 containerbackend 的三份实现
    （只用 stdlib net/http），而仓里的第三方在别的包（pgstore/sqliteadapter
    用 pgx、sqlite）。判据按行内子串匹配「零第三方依赖」且句中无别的仓名 ⇒
    判成「本仓自述」⇒ 与全仓 require 段对账 ⇒ 红。
修法（判据自己给的修法是「改掉这句声明」）：
  · 改写为不含触发词的等价表述：「容器后端这三份实现只用标准库 net/http、
    不引入任何外部模块」——事实一字未减，只是去掉会让行级匹配读成全仓自述的措辞。
## 兼容性实测
  · verify_repo_dep_claims.py --root . → 红 0 / 黄 0 / 信息 0
  · 站点生成物不受影响（site/ 无 diff），node 22 --check 通过
  · 只改 README 一句话，不改任何代码
关联：矩阵源 PR oagentkit/matrix-tools#286 的绿灯前置（该 job 读各仓默认分支）。

### 修复(containerbackend)：生命周期标记收敛为恰好一处 + 订正 docker.go 的定级版本号

矩阵侧 api-lifecycle 判据判红：containerbackend 包的「// 生命周期: Experimental」
出现在 8 个文件的包注释里，而判据要求**全包恰好一处**（一个包多处标记判红）。
- 保留 containerbackend/docker.go 一处（带完整定级理由）
- 删掉 6 个实现文件的转引行（dockersession / dockersessionexec / k8sjobsession /
  k8sjobsessionexec / k8sjobsessionpod / opensandboxsession，原为「见 session.go 的定级说明」）
- session.go 的散文式标题「# 生命周期：Experimental」会被标记正则命中 ⇒ 改写标题，
  定级语义与说明一字未减
- 顺带订正：docker.go 的标记写「v0.35.0 定级」，那是 2026-11-22 收编时（包还住在
  kernel）的旧数字，与本仓版本线（最新 v0.10.0）和 api-lifecycle.yaml 的
  since: v0.9.0 都不符 ⇒ 改为与清单一致的 v0.9.0
改动只涉及注释，不改任何行为。
## 兼容性实测
- go build ./... ✅ / go test -count=1 ./... ✅ / go vet ✅ / gofmt -l 空 ✅
- 矩阵侧 verify_api_lifecycle.py --root . ：红 0 / 黄 0
  （标记命中文件只剩 docker.go）
- 站点生成物随注释行数变化而更新（packages.md 4883 → 4877 行），
  用 node 22（CI 同版本，docker node:22 --check 通过）重生成
关联：矩阵源 PR oagentkit/matrix-tools#286（登记 bridge/einochat/convert +
记入 goagent-runtime@v0.10.0 快照欠账）——本 PR 是它的绿灯前置。

### 修复(cluster)：执行机 Start 失败后回滚 started 标志——启动失败=未在运行,允许重试

装配失败（注册/管线/循环）已回滚注册行并 cancel,但 started 标志留在
true,重试 Start 会被「已在运行」误拒。失败路径统一回滚,语义对齐错误
消息。

### 重构(bridge)：eino↔chat 转换函数提炼到共享包 bridge/einochat/convert（#60）

llmchat 与宿主各自的 eino→chat 适配器各持一份转换实现（toEinoMessages /
toEinoTools / 工具调用回映射）⇒ 上游修了自己那份、宿主那份不会跟着变 ⇒ 必然漂移。
修法：
- 新增 bridge/einochat/convert：把四个**纯形状映射**函数导出
  （ToEinoMessages / ToEinoToolCalls / FromEinoMessage / ToEinoTools）；
- llmchat 删掉自己的私有实现，改调共享包 ⇒ 两侧转换底座同一份；
- 边界不变：模型调用编排、per-call Option 透传、降级语义仍留在各自适配器；
- 位置纪律：共享包在 bridge 嵌套模块内（LLM SDK 边只出现在 bridge 内，
  主 module 的「零 LLM SDK import」声明面不变，ADR-0003）。
测试：共享包带独立表驱动用例（role 逐值映射 / 未知 role 报错 / 工具调用正反映射 /
Parameters 空串与非法 JSON Schema 三条路径）；llmchat 全量用例回归 -race 全绿。

- 杂务(deps)：pkg 地板抬到 v0.71.0（#294）

* chore(deps): pkg 地板抬到 v0.71.0（#294 地板波收尾）
* docs(site): 生成物追平——pkg 地板 v0.71.0 后的依赖面版本

- 杂务(deps)：依赖地板追到最新——github.com/oekit/concurrency v0.43.2

| 依赖 | 现地板 | 抬到 |
|---|---|---|
| `github.com/oekit/concurrency` | `v0.43.1` | `v0.43.2` |
| `github.com/oekit/logx` | `v0.14.0` | `v0.15.0` |
| `github.com/oekit/pkg` | `v0.70.0` | `v0.70.1` |
## 为什么
矩阵的**发版时刻地板时效**门禁（`verify_tag_floor --ref HEAD`）要求：各仓 HEAD
（= 下次发版会发出去的内容）的依赖地板，相对那一刻的依赖最新版本，不能已落后。
oekit 基座与矩阵模块都在高频发版 ⇒ 地板是**跑步机**，落后一格就会判红。
## 兼容性实测
本工具在提交前跑完 `go build` / `go vet` / `go test -race -count=1 ./...`（全绿才提交）
与 `go mod tidy -diff`（无漂移）⇒ 改动**只影响依赖版本**，零行为差异。
只改 `go.mod` / `go.sum` ⇒ 不需要 CHANGELOG 条目（版本段由下次发版的 `prewrite` 生成）。

- 杂务(api-lifecycle)：登记 bridge/einochat/convert 生命周期定级

新增包自 #60 引入（eino↔chat 纯形状映射提炼为共享包），此前未进
api-lifecycle.yaml ⇒ 矩阵侧判据按「新增包必须显式定级」判红。
- api-lifecycle.yaml: 登记 pkg/level=Experimental/since=v0.10.1/reason
- bridge/einochat/convert/convert.go: 包注释加 // 生命周期: Experimental 标记
  （判据要求恰好一处，且与清单级别一致）
改动只涉及声明面，不改任何行为。

- 杂务(deps)：依赖地板追到最新——github.com/oagentkit/agent v0.17.1

| 依赖 | 现地板 | 抬到 |
|---|---|---|
| `github.com/oagentkit/agent` | `v0.17.0` | `v0.17.1` |
| `github.com/oagentkit/guardx` | `v0.30.0` | `v0.30.1` |
| `github.com/oekit/concurrency` | `v0.43.0` | `v0.43.1` |
| `github.com/oekit/pkg` | `v0.68.2` | `v0.70.0` |
## 为什么
矩阵的**发版时刻地板时效**门禁（`verify_tag_floor --ref HEAD`）要求：各仓 HEAD
（= 下次发版会发出去的内容）的依赖地板，相对那一刻的依赖最新版本，不能已落后。
oekit 基座与矩阵模块都在高频发版 ⇒ 地板是**跑步机**，落后一格就会判红。
## 兼容性实测
本工具在提交前跑完 `go build` / `go vet` / `go test -race -count=1 ./...`（全绿才提交）
与 `go mod tidy -diff`（无漂移）⇒ 改动**只影响依赖版本**，零行为差异。
只改 `go.mod` / `go.sum` ⇒ 不需要 CHANGELOG 条目（版本段由下次发版的 `prewrite` 生成）。

- 杂务(deps)：依赖地板追到最新——github.com/oekit/concurrency v0.43.0

地板 bump：concurrency v0.40.0→v0.43.0、pkg v0.61.5→v0.68.2（logx v0.14.0 indirect 随升）。此前被 main 侧既有基线红（CHANGELOG v0.10.0 段缺失 + 站点生成物未同步，run 46279866801 起）卡住；红已由 #68 修复合入，本 PR 随之更新分支并补一次 packages.md 依赖版本面重生成（gen_reference_pages.mjs --check 绿），7 job 全绿。


- 文档(changelog)：预写 v0.11.0 待发版段

* docs(site): 生成物追平 v0.11.0 待发版段
* docs(changelog): v0.11.0 段补 site 生成物条目

- 文档(site)：生成物追平——依赖地板抬升后的依赖面版本

承接本 PR 的地板抬升（concurrency v0.43.2 / pkg v0.70.1 / logx v0.15.0）：
go.mod 地板抬升后，站点的依赖面表（site/src/reference/packages.md）
与仓库事实不同步 ⇒ CI「生成页同步校验」判红。
生成物用 node 22（CI 同版本）重生成，--check 复核通过。

- 文档(site)：生成物追平——依赖地板抬升后的依赖面版本

承接 9e84256（依赖地板追到最新）：go.mod 地板抬升后，站点的依赖面表
（site/src/reference/packages.md）与仓库事实不同步 ⇒ CI「生成页同步校验」判红。
生成物用 node 22（CI 同版本，docker node:22 --check 通过）重生成。

- 文档(site)：生成物追平——bridge/einochat/convert 登记后的包面与依赖面更新

承接 887c88d（api-lifecycle 登记 bridge/einochat/convert）：
登记新增包后，站点的生成页与 llms.txt 与仓库事实不同步
⇒ CI 的「生成页同步校验」判红。
生成物用 node 22（CI 同版本，docker node:22 --check 通过）重生成。

- 文档(site)：生成物追平——containerbackend 包行数统计更新（承接 #66 新增文件）
- 文档(site)：生成物追平——cluster 包行数统计更新(承接上一笔 +3 行)
- 文档(changelog+site)：补 v0.10.0 版本段 + 站点生成物追平（main 侧两门禁红修复）

红因双（v0.10.0 切段发版当晚遗留，与地板 bump 无关）：CHANGELOG 整个 [v0.10.0] 段缺失（tag 切段未预写）；站点生成物停在 v0.9.0 事实面。CHANGELOG 用家族工具 gen_changelogs.py（与 CI 同 SHA efa5dea）从 git 历史重生成——136 行纯增量、逐 commit 渲染不虚构；站点跑 gen_reference_pages.mjs 重生成（releases 补 v0.10.0 行 / packages+llms 收 bridge/einochat/convert 17→18 包 / gates 收 osb-e2e 行）。双门禁本地+CI 全绿。


## [v0.10.0] — 2026-11-29

### 新增(cluster)：三缝接线——DeltaSink 增量宿主通道 / worker 账本 / 任务身份面(#61 #62 #63)

- agentloop Config.DeltaSink:流式增量单出口交宿主(零值走既有 Bus/丢弃
  逻辑)——cluster worker 此前因 Joint+无 Bus 整体丢增量,跨副本传输归
  宿主选(PG 流表/NATS/…),runtime 不绑定(#61)
- cluster worker loop 接 Journal(c.store.Journal(),与 Joint 同源 pgstore):
  崩溃窗口按账本同 callID 续跑、幂等键不漂移,与单机同一安全语义;
  不给「忘了传就静默降级」的口子(#62)
- TaskIdentity→Task.Tenant→GateIdentity:宿主身份随任务跨副本,执行前
  注入 ctx,闸与工具读到与单机同源的身份面;pgstore board 持久化 tenant
  列(DDL + 幂等 ALTER 迁移 + 行转换单点 boardCols),内核 (Tenant,ID)
  开放键语义不变(#63)
- 接线验收:pg_cluster_wiring_test 一用例钉三缝(DeltaSink 收片/闸读到
  Tenant/账本 result_recorded),真 PostgreSQL、无 DSN 显式 skip

### 新增(containerbackend)：OpenSandbox 沙箱服务参考实现——第三份任务式执行后端

同一 ADR-0006 决策入列：lifecycle+execd+逐沙箱出站策略，stdlib net/http
不引官方 SDK；拆分同 dockerwire（语义/传输/禁网/执行四面）；单位转换
（TTL 秒/命令毫秒/预算 Duration）只在语义面做。隔离档位随部署形态自报、
执行幂等只到沙箱级——两条边界如实声明。注册面（README/api-lifecycle/
packages/llms/ADR-0006）三实现同步。

### 新增(runtime)：账本与裁决缝上提装配层——Config.Journal + SessionOptions.Reconcile（W4 续）

- Config.Journal：Runtime 级账本（kernel invocation.Store），所有会话获得
  「崩溃后按账本续跑」能力；buildLoop 透传到 agentloop
- SessionOptions.Reconcile：会话级账目裁决钩子覆盖（nil=不裁决）——裁决
  语义依赖工具集（纯只读可自动放行重做；变更类不猜），宿主按步骤工具集决定装不装
- 接缝用例两枚：Journal 透传（账目 planned→applied→result_recorded）+
  Reconcile 覆盖（uncertain 账目裁决回放，不重执行工具）
- 判据不另写：恢复/裁决/转移合法性全归 agentloop 与 kernel 既有用例

### 新增(preset)：五形态标准装配 + 样例互为锚 + api-lifecycle 全仓接入（#55）

ADR-004 (a) 路径落地：真装配非转发——把 NewEmbedded+NewSession+Run+Close
收成一次调用，并给每个形态自己的默认口径（转发不带口径，装配带）。
- preset 包（起步 Experimental，ADR-002 判据）：
  · Simple   一次性执行（simple/workflow 形态锚——workflow 的定步骨架
    仍是宿主代码，真执行器归 runtime#39，刻意不做）
  · ReAct    零值 Budget 补 DefaultReActMaxRounds=16（宿主显式上限尊重）
  · Longrunning 同 store 同 sessionID 即恢复；三元返回（状态必须在
    Close 前取——Session.Status 走 ensureOpen，中断时状态正是要看的）
  · MultiAgent 专家会话装配+贡献闭包+Convene；内容谓词经 Filter 注入
    （「无补充」是宿主词表，preset 不解释语义）
- 五形态样例重构为直接调用 preset（互为锚：preset 改坏 ⇒ 样例红），
  本地 go run 五形态全通（脚本化模型零外网）
- CI 新增「五形态样例执行」步（ADR-004 §四 conformance 第一件）
- preset 单测：零值 Budget 收口 + 显式上限尊重（loopModel 永不收口，
  没补上限则挂到超时——收口即证明）
- api-lifecycle.yaml 全仓接入（26 生产包，verify_api_lifecycle 红0黄0）：
  19 包补  标记；since=首个含该包的 repo tag
  （v0.9.0×20 / v0.10.0×6——agentiface、preset 与五形态样例未发布）
- README 包表 +preset 行；站点18 生成产物重生成（packages/gates/llms）；
  链接门禁35页通过；CHANGELOG 对账 ✅；全量 go test 绿

### 新增(agentiface)：三入口窄接口适配器（agentloop + contract）——agent#174

* feat(agentiface): 三入口窄接口适配器——agentloop + contract 边界（agent#174）
接口本体在 oagentkit/agent/iface（Agent 层自我描述，agent 仓 ADR-001）；
本仓是 tier 5 装配层、三套语义唯一能同时看见的地方，出两个适配器：
- agentiface.Agentloop：会话制入口映射（SessionID 必填 / Status 是 contract
  词表值原样透传 / 错误路径过程态收口到终态——实测模型失败时 res.Status=running，
  不能把过程态当结论交付）；OnEvent 显式拒绝（事件面=kernel eventbus，
  ADR-0010 拒收平行事件面）
- agentiface.Contract：宿主 RunContext 读面 + Exec 注入；执行体未收口时
  按 ctx 错分类补终态（宿主状态机裁决不覆盖）；实测勘误——contract 没有
  Run/Step，是边界接口+状态词表（ADR-001 §一）
- TestContractStatusLiteralsAlignWithAgentAdapter：跨仓词表对齐链的
  runtime 半边（agent 侧字面量 ⇄ contract 常量，两侧任改即双红）
- go.mod：agent v0.16.0 → v0.17.0（基座先行——iface 随 v0.17.0 发布）
- README 包表登记；api-lifecycle：本仓在 ADR-002 §三 第二批（清单随批次接入）
go build/vet/test ./... 全绿（16 包）。
Refs oagentkit/agent#174
* docs(site): 重生成 reference 页与 llms.txt——收 agentiface 包（gen:reference --check 同步）
Refs oagentkit/agent#174

### 新增(examples)：五种标准入口样例矩阵 + 站点导航页（#46）

按开发形态（非部署形态）组织的五个最小可跑样例，每形态 go run 即通、
README ≤10 行 + tier/依赖标注：
- simple：模型+工具最小闭环（Run）
- react：自主多 Turn 循环（Run/Turn/ToolCall）
- workflow：固定 Step 样例级拼装，语言步骤嵌 Run——定步执行器正主
  = #39 条件立项（ADR-0010），样例不抢跑（缺口结论成文）
- multiagent：blackboard.Convene 多专家轮转 + dispatch.Guard Handoff
  白名单；两位专家两会话（W4 会话级 System/Tools 覆盖互不泄漏）。
  ⚠️ 装配选择：agent/router 是 LLM 意图分类原语（eino 耦合），装配即把
  eino 拖进主模块（破零 LLM SDK 声明面）——改装配 eino-free 的
  blackboard+dispatch，边界结论进样例注释与站点页
- longrunning：Interrupt 注入中断（Status 读出 failed）→ 同 ID Resume
  （副作用不重放，Status 转 succeeded）——W5 观测面顺带展示
站点：guide/entries.md 五形态导航页（跑一遍/tier 组合成本表/两条边界
结论/七词词汇侧重）+ config.ts 入门栏注册；对接 matrix-tools#258 场景表
互链与 agent#175 七词词汇基准。
验证：五形态 CGO_ENABLED=0 go run 全通；go test ./... 全绿；
check-links 35 页过；check-dep-edges 过；gen:reference 无漂移。
#46

### 修复(containerbackend)：OpenSandbox 真服务验收修线上契约差异——NDJSON 帧 + 端点归一化

真服务（opensandbox-server + execd release-1.2.1）验收抓出与 spec 的字节面
差异，按官方 SDK 口径对齐：①执行流实际是 NDJSON（裸 JSON 行 + 空行分隔），
不是 data: 帧——解析器两帧都认、流尾事件收口（opensandboxexec.go）；②端点
应答可无 scheme 与 headers，按 lifecycle scheme 补齐（opensandboxwire.go）。
另钉住 execd 版本边界：argv 形态需 release-1.2.x+（v1.1.0 把 command 标
required 会 400），不回退 shell 形态——注入面不请回来，宁可响亮失败。
新增真服务验收用例（opensandbox_real_test.go，GAK_OSB_E2E_* 门控、缺省显式
skip）：金线/非零退出/禁网下发读回三面；假服务夹具同步改真帧形态。

- 文档(readme)：执行后端一节落地——三份参考实现接线/升级边界 + osb-e2e 真服务验收入口

包注释一直指着「README 的执行后端一节」而该节不存在（悬空指针）——补齐：
三份参考实现（Docker/K8s Job/OpenSandbox）的接线示例、Experimental 升级
边界（照抄改造比锁版本稳）、两条实现侧前提（K8s 禁网档要 CNI 实现
NetworkPolicy；OpenSandbox argv 形态要 execd release-1.2.x+）。Makefile 新增
osb-e2e 真服务验收入口（前置缺失明确报错，不静默跳过），登记面指向 kernel
的 docs/acceptance-paths.yaml；站点包导览表同步三实现口径。

- 文档(site)：生成页随 Config.Journal 提交重生成——packages/llms 事实面追平

368e329（账本与裁决缝上提装配层）落地后生成页同步校验红：llms.txt 与
reference/packages.md 的仓库事实面落后。npm run gen:reference 重生成，
--check 复核绿。

- 文档(site)：生成页随 v0.9.0 重生成——releases 补 v0.9.0 段、llms 版本面追平

npm run gen:reference 按仓库事实重算：预写段落 main 后 releases/llms
的事实面变了（v0.9.0 tag 已打），预写时生成的产物已过期——CI 生成页
同步校验的执行体（#43 同款后续）。


- 格式：gofmt 清理存量(loop_test / llmchat_test / pgstore.journal)

## [v0.9.0] — 2026-11-28

### 新增(trace)：统一 Trace 可观测——run_id 贯通 + Session/Run/Turn 读模型 + 运营八问（#42 W5）

* feat(trace): 统一 Trace 可观测——run_id 进事件面 + Session/Run/Turn/ToolCall 读模型 + 运营八问（#42 W5）
run_id 贯通（agentloop）：
- 每次 Run/Approve 铸造执行身份，emit/emitDelta 注进每个事件 payload；
  Result.RunID 同源可对账；cluster 结果载荷带 run_id（跨副本回传）
- 模型调用失败 ⇒ session_status{failed, error} + ctx 存活时落终态快照
  （Joint 单事务；ctx 已取消 = 留待恢复不落终态）——「哪次模型调用失败/
  为什么 failed」从此可回答
- 挂起事件补 pending_call_id 且改到提交前（原顺序在 Joint 形态下事件
  挂在提交后 = 永远等不到下一次提交，必丢）
- 审批闸失败：只发事件不提交——中途失败遵循「最后干净快照为恢复点」
  原则（提交会写下被 verifyHistory 判篡改的历史，会话被写死）
- 计量面：chat.ChatResponse.Usage（新增，nil=未上报不猜）随 round
  事件出面
trace 包（新，读模型）：
- Collector 挂任意 Observer 注入面，投影 Session→Run→Turn→ToolCall
  层级（事件是真相，不落库不改事件面）；载荷双形态判值（进程内原生
  类型 / PG·SQLite 往返后 JSON map+float64）
- 八问查询：RunCount / TurnCount / SlowestToolCall（call_id 配对计时）/
  Failures（RunID+失败轮次+原因）/ PauseReason / TerminalFailure /
  Usage 聚合；问 5（Worker 身份）指路 cluster Board() 任务板判据面
  （cluster 用例钉 Owner+Fence）
用例：trace 三用例端到端钉八问（含 JSON 载荷形态）+ cluster 问 5 用例；
全量回归 + race 全绿；README 补 Trace 节与包表；站点投影重生成。
#42 #37
* docs(adr): ADR-0011 事件命名法与 Trace 身份面裁决（#42 修订输入验收件）
三形态实况核对后的裁决：
- 全栈命名法 = snake_case（kernel eventbus ~40 常量为法，不改名——
  破坏性 rename + 消费方连坐，拒绝）；总纲点号词表作语义清单吸收
- agentloop 6 个 agent.* 点号常量是既有事实面：冻结不再新增，新词
  一律 snake_case；与 kernel 同义词并存期各自成文，对齐是后续独立议题
- Run 身份走载荷键 run_id，不新造 run_started 事件族（round 序列 +
  session_status 已表达边界；载荷键纯加法，一轮四事件判据不动）
- Worker 身份不进事件面：Owner/Fence 在 taskboard 判据面，投影指路
  cluster.Board().List——观测面不复制判据面
验收件：词汇 → 统一层级视图投影表（执行层 6 词 + 载荷键 + 任务板 +
机制层语义清单四行族）；trace 包文档与 README 可观测节指回 ADR。
#42

### 新增(runtime)：会话级配置分层 + 产品入口对齐（#41 W4）

配置分层（SessionOptions 覆盖，判据=不泄漏）：
- System / Budget / Tools 三件覆盖：nil=继承 Runtime 级，非 nil=仅本会话；
  带覆盖的会话在 NewSession 即装配会话级 Loop（装配错误 fail-fast，不等
  首跑），无覆盖走共享 Loop（零额外成本）
- Observer 覆盖：附加在 Runtime 级之上、按 sessionID 过滤；detach 登记到
  Runtime.Close 统一收尾（与 trackSessionStop 同锁，关闭竞态不漏不重）
- 五用例钉「不泄漏」：System 覆盖只进本会话首跑 / Budget 掐点只掐本会话
  （timed_out vs 自然终态对照）/ Tools 换面 refused 不施加而基座正常施加 /
  Observer 过滤 + Close 幂等 / 覆盖工具面有审批需求而无闸 ⇒ NewSession
  fail-closed
产品入口对齐（README 最小接入 / quickstart / embedded+standalone 模板页 /
两示例）：统一到 NewSession → session.Run 形态，rt.Run 标注为兼容入口；
修 quickstart 的 chat.Model 签名错误（实为 Chat(ctx, ChatRequest)
(ChatResponse, error)）；补配置分层与恢复锚点说明。两示例实跑验证
（恢复不重放：施加次数恒 1）。
#41 #37

### 新增(cluster)：失败模式 e2e 矩阵 + CloseGraceful 排空收尾 + SideEffectTTL 旋钮（#40 W3）

失败模式矩阵（cluster/pg_cluster_failure_test.go，真 PG，六用例）：
- 租约续期：执行 > 2×TTL 的长任务，竞争认领在整个窗口恒被拒（续期
  节拍顶住；失灵即双执行入口）
- 双活窗口：旧持有者带过期令牌回来 Finish 被拒（ErrLeaseLost）、其
  过期结论不得出现在事件面（只有接管方一条结果）
- uncertain 跨副本：Safe 未声明 + 执行体报错 ⇒ res.Uncertain 经事件面
  回传等待方（携调用 ID，不阻断终答）
- 取消 vs 在途：Close 封口有界返回、执行体感知取消、任务不悬空（租约
  到期可接管）、接管后成功施加恰一次
- 优雅关闭排空：在途自然收场不被封口、收场后任务终态、重复收尾幂等
- 排空超时回落：ctx 到期回落取消语义并如实返回错误（不静默成成功）
CloseGraceful（新）：停止认领新任务（认领前后双检排空信号，竞争赢下
的一单立刻归还）→ 在途自然收场 → 关池；worker 专用 WaitGroup 与转发
器分离（转发器不参与排空）。Close/CloseGraceful 幂等（atomic CAS），
收尾后五入口 fail-fast（Start 拒绝已关闭实例）。
SideEffectTTL 旋钮（新）：副作用闸租约从硬编码 30s 提为 Config 字段
（零值 = DefaultSideEffectTTL）。实弹发现：取消路径上 Safe 失败的闸
回收（Abandon）用已取消 ctx 静默失败 ⇒ 闸被扣到 TTL、接管方首轮可能
contended——安全不变量不破（不重复施加）但接管延迟下限 = TTL；根治
在 kernel 侧（清理 ctx 必须 cancel-proof），另提上游单。
README 补失败模式矩阵/收尾语义/已知边界；站点投影重生成。
#40 #37

### 新增(runtime)：会话一等对象——NewSession/Session.Run/Status/Approve + Close 幂等（#38 W1）

* feat(runtime): 会话一等对象——NewSession/Session.Run/Status/Approve + Close 幂等 fail-fast（#38 W1 切片1+4）
- Session 对象：NewSession 打开（不制造状态，历史由快照承载）、session.Run
  与 Runtime.Run 同锚点语义、Status 投影自 checkpoint 快照（只读不解释，
  不另造状态面）、Approve 补上挂起→恢复的模板层接缝（Loop.Approve 此前
  未暴露，挂起后宿主无法经模板层落决策）
- Runtime.Run/Approve 薄委托到 Session（兼容入口）；空 sessionID 装配期
  fail-fast（匿名会话历史互相碰撞）
- Close 幂等（重复 Close 返回 nil）+ 关闭后 NewSession/Run/Status/Approve
  一律 fail-fast（存储已收尾，不炸含糊的驱动层错误）
- 七用例钉判据：空 ID 拒绝 / 会话端到端 / 双入口历史共享 / 状态生命周期 /
  挂起幂等短路+Approve 续跑副作用只施加一次 / Runtime.Approve 兼容 /
  Close 幂等与事后 fail-fast
判据不另写：状态词表与终态分类仍归 kernel contract；执行可变状态仍在
agentloop runState 与快照序号闸。
#38
* docs(site): 生成页随 #38 重生成——runtime 包行数/文件数 + 补 v0.8.0 版本段投影
npm run gen:reference 按仓库事实重算：session.go 落地后 runtime 包
1→2 文件、201→329 行；releases/llms 的 v0.8.0 事实面此前过期（预写
时生成的产物），一并追平。CI 生成页同步校验的执行体。
#38

- 构建(bridge)：地板追到 runtime v0.8.0（回迁后 yi-nology path 首版）

- 文档(adr)：ADR-0010 执行接口两模型分立——Loop/Pipeline 边界定型（#39 切片1）

- 边界判据=谁决定下一步：Loop 下一步由模型定（自主决策），Pipeline
  （若立项）由依赖图定（确定性流程）——不压成一个执行模型
- 共享的是 Run/Step/Checkpoint/Event/Cancellation 语义与读面，不是控制流
  抽象；判据仍全归 kernel（checkpoint/eventbus/roundguard/sideeffect）
- 家族组合规则钉死：流程力学组合 oekit/workflow、Multi-Agent 拓扑守卫
  组合 oagentkit/agent/dispatch——本仓不自造流程引擎与拓扑守卫；换执行
  模型不换副作用闸
- Pipeline 执行器条件立项（有消费方才建）；反例面（不共享 Round/回合）
  与拒收面成文，防统一压力与第二套引擎
- README 执行模型节留摘要指回 ADR；站点投影重生成（ADR 9→10 篇）
#39 #37

- 文档(site)：生成页重生成——releases.md 补 v0.8.0 段、llms.txt 地板随 kernel v0.80.0

npm run gen:reference（gen_reference_pages.mjs）按仓库事实重算：
v0.8.0 tag 落地后 releases 与 llms 的事实面变了，预写时生成的产物已过期
（CI 生成页同步校验红）。


## [v0.8.0] — 2026-11-26

### 新增(cluster)：claimNext 单次 Claim + README 裁定段（#24 方案 C①）

* feat(cluster): claimNext 单次 Claim 形态 + README 裁定段——runtime#24 方案 C①落地
- claimNext：筛出首个可领候选后只 Claim 一次（对齐 kernel/worker.Loop），
  消掉竞争激烈时每拍 n 个 FOR UPDATE 认领事务（认领风暴）；
- README cluster 节补「为何不整段换 kernel/worker.Loop」（Loop 同样 O(n) List
  + 强制 Registry 不存在 = 语义扩容；家族先例 kernel#507 同形不抽）；
- O(n) List 根治=pgstore 实现 taskboard.ReadyBoard.ClaimReady，另行排期。
Fixes #24（方案 C① 落地；C② ReadyBoard 挂账后续 PR）
* docs(site): 生成页随 claimNext/README 改动重生成（16 产物同步）

### 修复(sqliteadapter)：Complete 的写回判定与 pgstore 对齐——写回没落到判定时那行 ⇒ ErrLeaseLost

runtime 侧三处实现（`pgstore` / `sqliteadapter` / `examples/reference-runtime`）
在 kernel v0.78.0（v0.76.0 ⊂ v0.78.0）上已按新契约落地，共享套件的新子判据
「租约过期后完成被拒」在本仓 **PASS**。
本 PR 只收一处**两侧口径不一致**：同一个事实——「这次完成确实落在**判定时那一份**
行上」——pgstore 判了（行锁 `FOR UPDATE` + 命中行数 ≠ 1 ⇒ `ErrLeaseLost`），
sqliteadapter 没判（`UPDATE` 只带 `WHERE id = ?`，且不看命中行数）⇒ 同一事实两份
判据，必然漂移。
处置：sqliteadapter 的写回改成**条件写**（`UPDATE` 带 token + state 谓词，与同
文件 `Release` 路径的 `releaseOrComplete` 同款）+ 命中行数判定（≠ 1 ⇒
`ErrLeaseLost`，不静默成功）。
影响：happy path 行为不变；只在「判定与写回之间那行被换了令牌或状态」时，由静默
成功改为 `ErrLeaseLost`。
顺带更正注释：那条判据落在 kernel **v0.76.0**（原注释写 v0.77）。
验证：
- `make check` 全绿（vet + 全量测试含真 PG + 依赖面门禁）；
- 共享套件新子判据「租约过期后完成被拒」在 sqliteadapter 与 pgstore 均 PASS；
- `go build` / `go vet` 通过；改动文件 `gofmt` 干净。
Co-authored-by: zhangyi01 <zhangyi01@kylinos.cn>

### 重构(boundary)!：org 归属回迁——module path 变回 yi-nology（v0.8.0）

* refactor(boundary)!: org 归属回迁——module path 变回 yi-nology（v0.8.0 破窗）
仓库已迁回 yi-nology（runtime#34 公告）。module path：
github.com/oagentkit/goagent-runtime → github.com/yi-nology/goagent-runtime；
bridge 嵌套模块同步（.../bridge）。
- 全仓自身路径重写（代码/配置/文档/生成页，含对 kernel 的引用回改）；
- 生成页重生成（16 产物同步）；
- build/vet 全绿（scratch replace 指向本地已回改 kernel 验证；
  runtime tag 等 kernel v0.80.0 先行后发）。
v0.8.0 起回 yi-nology 路径；v0.7.0-0.7.1 的 oagentkit tag 只能经 oagentkit
路径消费（go.mod 声明即事实）。
* build: kernel 地板追到 v0.80.0（回迁后 yi-nology path 首版）
* build: kernelFloor → v0.80.0 + 生成页重生成

- 构建：依赖地板追到最新——goagent-kernel v0.79.0（v0.78.0 之后 kernel 发了地板收口版）

- 文档：补「本仓依赖的矩阵内仓」声明——矩阵 README↔go.mod 对账门禁（agent/goagent-kernel/guardx）
- 文档：矩阵层位声明行——tier 5（装配层）

矩阵 verify_repo_tiers 门禁要求 AGENTS.md「矩阵分层：**tier N（层名）**」
规范行 + README.md「—— oagentkit 模块矩阵 **tier N**（层名…）」定位行。
modules.json tiers 映射同步补 4/5。


## [v0.7.1] — 2026-11-26

- 构建：依赖地板追到最新——kernel v0.78.0 / guardx v0.30.0 / pkg v0.61.5（入驻 oagentkit 矩阵后的地板时效对齐）
- 构建(bridge)：嵌套模块 go.sum 落地 + CI job——bridge/llmchat 与 bridge/einotool 进门禁

runtime v0.7.0 tag 后 bridge 的依赖可解析（eino 0.9.23 随 llm v0.27.0 的
模块图解析）；CI 补 bridge job（build+vet+test），LLM SDK 边从此有门禁守着。


## [v0.7.0] — 2026-11-26

### 新增(agentloop)：接上工具调用账本——执行前落 planned、恢复按账本续跑

- 5edc368

### 新增(storage)：工具调用账本存储面——PG/SQLite 两份 DDL + invocation.Store 实现

- 89a8a0d

### 修复(site)：锚点落位认「读者意图」不认框架改写的 hash——修掉连跳两次的抖动

上一版（#19）把滚动接管做完了，但线上仍会抖。真实计时抓拍（headless Chrome，
线上 recovery.html）显示：落位**正确**（scrollY=1207、标题 top=70）之后，框架
随滚动改写了地址栏的 hash，守卫照着改写后的 hash 追 ⇒ 页面被拽上去两次
（1207 → 631 → 76）。
改写 hash 的是主题自带的 @vuepress/plugin-active-header-links：它随滚动把
「当前所在章节」写进地址栏（监听 scroll → 比对各标题 offsetTop →
router.replace({hash})）⇒ **地址栏里的 hash 是框架的派生态，不是读者的意图**。
改动：
- 落位目标改为「读者明确要的锚点」（URL 初始 hash / 点锚点 / 路由 push /
  前进后退），不再每拍去读 window.location.hash；
- 框架的「当前章节」判定与落位偏移对齐（define 覆盖 __AHL_OFFSET__：章节起点
  = 标题 offsetTop，而落位把标题放在导航栏下方 70px ⇒ 落位点落在**上一节**里
  ⇒ 插件会立刻把深链锚点抹掉）；
- 自己发起的滚动不再被接管窗口改写（否则点「最后一个小节」会被拽回旧目标）；
- 目标够不到顶时按文档底部落位并交还滚动权（否则接管窗口不关 ⇒ 读者上滚被劫持）；
- 落位期间把地址栏的 hash 钉在读者要的锚点上（框架会按「读者在页首」清空它）；
- 路由初始导航完成前不许动路由（否则 replace 会把待执行的初始导航顶掉 ⇒ 整站
  落到首页）。
实测（headless Chrome，真实计时，非虚拟时间）：
- 深链 #uncertain-另一种死法 ⇒ 一次落位 scrollY=1207、标题 top=70、hash 不漂；
- 侧栏目录项 ⇒ 一次落位 top=69；标题旁原生锚点 ⇒ 一次落位 top=70；
- 线上旧版（#19）对照：点侧栏后被拽到 y=76（标题 top=624，偏 555px）。

### 修复(site)：锚点落位等「布局已定」再滚——接管框架按陈旧布局算的平滑滚动

- fcbbceb

### 修复(site)：锚点落位按「布局已定」再滚——接管框架按陈旧布局算的平滑滚动

- 75ed374

### 修复(site)：接管 hash 定位 + 对齐循环持续复查（消除「目标已在位就收工」的早退）

- 32f7403

### 修复(site)：锚点落位别再抖——内容长高后重新对齐 + 同 hash 点击也滚

mermaid 图是纯客户端渲染的：围栏在构建期只产出一个空容器，SVG 要等浏览器里
mermaid.render() 跑完才注入 ⇒ 容器高度从几十 px 长到几百 px（本页三张图合计
约 1160px）。而锚点定位（浏览器 hash 定位 + vue-router 的 scrollBehavior）
算在「内容还没长出来」的那份布局上 ⇒ 落位按旧布局算，与最终位置差出几百 px
（实测 recovery 页偏 577px；开了平滑滚动时甚至被 Chrome 的 scroll anchoring
顶到页面底部），冷/热加载还时对时错 ⇒ 观感就是「抖」。
三件事互相抢同一个滚动位置：浏览器 hash 定位、vue-router 的平滑 scrollBehavior、
Chrome 的 scroll anchoring。谁最后落地取决于时序 ⇒ 判一次必然不稳。
改动：
- ① 对齐循环：每 250ms 复查目标在不在位，不在位就数值化地滚过去（位置自己从
  此刻的 rect 算，滚动自己做 ⇒ 不受 scrollIntoView 的陈旧位置影响），顺带打断
  在飞的平滑滚动。循环「稳了」的判据是「滚动位置连续 2 秒没动 且 目标已在位」——
  不是「目标已在位」（框架的平滑动画会从目标旁边滑过去那一刻，收工就等于把最后
  一棒让给了它）。
- ② 标题加 scroll-margin-top（导航栏高度 + 余量）：否则锚点标题会被 fixed 导航栏
  压住；这份偏移是浏览器、scrollIntoView 与本页判据共用的唯一口径。
- ③ 同 hash 锚点点击自己滚一次：vue-router 判它「重复导航」⇒ 不触发
  scrollBehavior ⇒ 点击完全没反应。
- ④ Mermaid 组件在渲染队列排空时派发信号，供上面的循环判「这一批图渲染完了」。

### 修复(执行完整性)：闭合评审 P0-01/02/03/04/06/07/08 与 P1-02（审批不绕过、竞争不 Panic、结果不串轮、收尾不半截）

第三方联合源码评审逐条核实后修复 8 项，每项带回归用例；关键项做过反向验证
（临时回退修复 ⇒ 用例必红）。
P0-06 资源竞争不再 Panic：kernel 的 contended 是「正常判据」（OutcomeContended +
nil error，刻意不返 error），装配层原走 default 分支盲调 err.Error() ⇒ 空指针。
补 KindContended 词表 + 显式分支；未定义 outcome 也不再盲调（失败形态是变红，
不是 Panic）。
P0-08 声明要审批的工具不再被静默放行：runtime/cluster 的装配面此前没有
ApprovalGate 字段 ⇒ 标准模板里 NeedsApproval=true 的工具直接执行。现暴露审批闸
并在**装配期** fail-closed：有工具要审批却无闸 ⇒ 构造失败（nil 闸 ≠ 放行）。
P0-01 异步审批恢复带回原始参数：此前只重建 ID+工具名 ⇒ 执行体收到空参数，
施加的不是获批的那个动作。现从挂起快照取回完整 ToolCall。
P0-07/P1-02 Loop 的可变状态改为每次执行独立（runState）：seq/pendings 原挂在
Loop 上 ⇒ 并发会话互相串扰（跨会话事件被并进别人的事务、序号回退导致提交被判
陈旧）+ 失败执行的事件滞留到下一次执行。
P0-02 同会话第二轮不再拿到第一轮的结果：结果事件按 sessionID 过滤，而 sessionID
是长期会话身份 ⇒ 等待方从事件流开头扫会先撞上上一轮的结果。等待起点改为「本次
投递前的事件面水位线」（事件 ID 单调 ⇒ 本轮结果必在其后）。
P0-03 结果事件与任务完成同事务（pgstore.Finish）：原先分开写 ⇒「任务已完成但
结果没到」或「旧执行者的结果已对外可见而任务没完成」两类半截状态。任一失败整批
回滚 ⇒ 任务保持可恢复状态。
P0-04 业务幂等键跨会话重试不再被判动作身份冲突：kernel 的动作身份三元组含
Resource，默认资源键掺 sessionID ⇒ 同一次业务动作换个会话重试即 ErrActionConflict
（判 failed 而非 replayed）。默认资源键在声明业务幂等键时改用业务口径，并新增
Tool.ResourceKey 供宿主显式声明真正的互斥域。
门禁：把 go test -race 接进 Makefile 与 CI（竞态判据要有人跑它；-race 在 Linux
强制要求 cgo，故显式写 CGO_ENABLED=1）。
评审中未在本 PR 闭合的项（需架构级改造，判据归 kernel）：P0-09/P0-10（执行前
落调用身份的 Tool Invocation Journal）、P0-05（Fence 传到工具执行体）、P1-01
（服务端批量认领）、P1-03（Complete 的租约有效期口径属 kernel 契约缺口）。

### 重构：org 归属迁移 + roundguard 新路径 + 家族钦定适配器（v0.7.0）

* refactor!: org 归属迁移 + roundguard 新路径 + 家族钦定适配器（v0.7.0 破窗）
① module path：github.com/yi-nology/goagent-runtime → github.com/oagentkit/goagent-runtime
（仓已迁入 oagentkit org，见 #22；旧 URL 经 GitHub 重定向可继续访问）。
全仓 import/文档/site 引用同步改写。
② kernel 地板：github.com/oagentkit/goagent-kernel v0.77.0（kernel 同波改名 +
对话域七包上抛，roundguard import 改指 github.com/oagentkit/agent/roundguard）。
③ 家族钦定适配器（嵌套模块 bridge，LLM SDK 边只在 bridge 内——主 module
「模型接缝只有 chat.Model、零 LLM SDK import」的声明面不变）：
- bridge/llmchat：oagentkit/llm → chat.Model（裸模型路径承接工具调用；
  流式逐片搬运 + DeltaAggregator 归并出最终响应）
- bridge/einotool：eino InvokableTool → pipeline.Tool（副作用闸字段不猜）
④ AGENTS.md 白名单补 invocation（pgstore/sqliteadapter 实际 import 面，
文档漂移修正）。README 补 bridge 两包与接缝声明。
发版顺序：kernel v0.77.0 → agent v0.16.0 → 本仓 v0.7.0 → bridge/v0.1.0。
cluster 池接线复评（vs kernel/worker.Loop、queue/worker.Pool）另开 issue，
不在本 wave 夹带。
* fix: go.sum 补齐新路径条目——kernel v0.77.0 / agent v0.16.0 tag 落地后的真实 tidy
* fix(taskboard): 三套 Board 实现补 Complete 凭据面——租约过期拒收（kernel v0.77 boardtest 新判据）
kernel v0.76.0 起 taskboard.Complete 的凭据面 = 令牌 + 租约未过期
（ErrLeaseLost；判据走 taskboard.LeaseHeld 单点）。本仓三套实现随 kernel
v0.77.0 地板补齐，判定与写回在同一事务内（与 Renew 同一纪律）：
- examples/reference-runtime（内存）：s.clock() 锁外取 + LeaseHeld
- pgstore：lockTask 行锁内 nowIn + boardRow.held + 条件写回
- sqliteadapter：同事务读行 + boardRow.held + 条件写回
boardtest 新增子判据「租约过期后完成被拒」三实现全绿。
站点生成器同步：KERNEL_MOD/站点 URL 改指 oagentkit；pitfalls.json
kernelFloor v0.75.1→v0.77.0；16 个生成产物对账绿。

- 文档(site)：站点口径同步 kernel v0.75.1 + 参考页重生成
- 文档(site)：生成页随 v0.6.4 合流 + race 门禁重生成（门禁体系页新增 race 作业与 make race 目标）

## [v0.6.4] — 2026-11-24

- 文档(site)：生成页随 v0.6.4 段重生成——版本记录页 + llms.txt 追平

站点的「版本记录」页与 llms.txt 是**生成物**（由 site/scripts/gen_reference_pages.mjs
从仓内 CHANGELOG.md 投影），手改会被 CI 判红。本提交只重生成，不手改内容。
- 版本记录页新增 v0.6.4 一行；
- llms.txt 的「已发布版本 13 个，最新 v0.6.4」随事实面追平。

- 文档(readme)：v0.6.4 发布面——补「版本与发布」入口（README 原本无版本面）+ 记下 tag 快照必须含本版段这条纪律

README 此前**没有任何版本面**：下游落到仓库首页看不到发布说明入口、也不知道版本号
的事实源在哪。本节补三件事：
① 发布说明入口（GitHub Releases + 仓内 CHANGELOG.md + 站点「版本记录」页是它的投影）；
② 版本号的事实源指明是 tag 与 CHANGELOG——本 README 不抄第二份版本号（抄了只会漂）；
③ 一条纪律：`go get` 拿到的模块里 CHANGELOG 必须含该 tag 自己那一段，tag 打在 CHANGELOG
   生成之前就会缺段——v0.6.3 就是这么缺了一段（CI 的「CHANGELOG 同步校验」作业判红），
   其修复随 v0.6.4 出货。
本版零代码变化（Go 代码零改动）。

- 文档(changelog)：清流氓本地 v0.6.2 tag 后按远端边界重生成——CI 对账归一

根因：本会话早前 git tag v0.6.2 本地成功/推送失败（远端已被并行会话占用），
本地从此留了指向 rebase 前旧提交的流氓 tag，切段边界与 CI（远端 tag=73feddd）
不同 ⇒ 本地对账恒过、CI 恒红。tag -d + fetch --tags --force 后按远端边界
重生成，两侧对齐。

- 文档(changelog)：v0.6.3 段改由生成器产出（手写段与对账产物不一致，CI 判红）+ releases 追平
- 文档(changelog)：补 v0.6.3 版本段（tag 已打，生成器对账）+ 站点 releases/packages 追平

v0.6.3 tag 已打但 CHANGELOG.md 缺该版本段 ⇒ CI「CHANGELOG 同步校验」判红
（v0.6.1/v0.6.2 同款收尾工序）；站点生成页随段重生成。


## [v0.6.3] — 2026-11-24

### 新增(agentloop)：工具事件拆成执行前请求+执行后收口（批669 面2 事件映射的上游前置）

EventToolCall 语义收紧为**执行前**的请求事件（payload 补 args——宿主 SSE
工具卡在卡创建时即拿到参数）；新增 EventToolResult 收口事件（call_id/tool/
outcome/content），两侧 call_id 配对；审批闸拒绝以 tool_result 收口
（outcome=approval_denied、content=拒绝观察）。outcome 复用 pipeline.Kind
词表 + approval_denied 专用值。执行前后的发射点在同一顺序代码段内（与
「回填与提交同段」同一纪律）。
宿主映射（bianque 批669）：agent.tool_call→agentrun tool_call（卡创建含参）、
agent.tool_result→agentrun tool_result（卡收口含结果）——loop 路径的 SSE
工具卡与既有 agentrun 路径同形态。相关测试口径同步（一轮四事件→五事件）。

- 文档(changelog)：补 v0.6.2 版本段（tag 已打，生成器对账）+ 站点 releases 追平

## [v0.6.2] — 2026-11-24

### 新增(agentloop)：tool_call 事件补结果字节数（审计轨迹面）

执行轮 EventToolCall payload 增加 bytes=len(result.Content)——宿主落
工具轨迹日志只记长度不记内容的既有纪律需要该维度；审批拒绝等无结果
的调用轮不带本键（桥接方按缺省处理）。判据：counter 返回 "ok" →
bytes=2 断言。

### 新增(make)：真集群验收入口随判据体落到本仓（#418 的可复跑入口）

判据体随边界从 goagent-kernel 迁到本仓，可复跑入口（make k8s-e2e）一并搬过来——kernel 侧那个目标指向已删目录，是悬空入口（跑必失败，且让人误以为该路径在那个仓可跑），已撤。站点生成页随新目标重生成。

### 新增(chat)：#11 收口——承载面扩展（工具片段+usage）+ 框架归并器 + Joint 模式 delta 实时

#11 的验收标准是「流式宿主不再写聚合桥」。v0.6.0 的 OnDelta 只搬走了
「逐片投递」，**归并**（按 Index 归并工具调用、usage 累计）仍留在每个
宿主手里——各写各的、各踩各的坑。本笔把那段收进框架。
① 承载面（chat/chat.go）：Delta 增加可选的 ToolCall 片段与 Usage 计量
   （可选字段 ⇒ chat.Model 契约一字未改，非流式宿主零改动）。
② 归并器（chat/stream.go）：DeltaAggregator 按 Index 归并工具调用、累计
   usage、拼接文本——**唯一一份**实现，宿主用它拼响应。
③ loop 接线（agentloop/loop.go）：
   - 挂载条件从「Emitter 非 nil」放宽为「Emitter 或 Joint 非 nil」——
     此前事件随快照落库的形态（standalone/cluster）里流式增量静默消失；
   - Joint 形态下增量**只即时广播、不落事件行**（观测面 ≠ 状态面：落进去
     会污染状态面，也会打破「一轮四事件」判据）；
   - 修正一处说谎的注释：联合提交失败时本批事件**作废**（不是「保留待下轮
     重试」——重试是重跑该回合，把上一批挂着等下一轮提交等于混两轮事件）。
④ 判据：chat 包从零测试到 6 条（归并/usage/文本/非法 Index 丢弃/词表）；
   agentloop 新增 Joint 形态用例（逐片广播 + 不落事件行 + 状态面四事件
   不受增量影响）。
⑤ 文面：站点 chat.md 的**过期签名**改正（Chat(ctx, messages, tools)
   (*Response, error) / Response / ToolDecl 全都不存在），依赖图改正
   （chat 零外部依赖）；补流式旁路段；README 补「流式模型」小节；
   新增 ADR-0009（形态取舍：不采纳拉取式 Streamer 的理由）与 ADR-0008。
本地校验：make check 全绿；site build 33 页、链接门禁 32 页全过。

### 修复(storage)：#10/#12 收口——判据面零驱动边（门禁化）+ 驱动名选型红线 + ADR-0007

#10 的代码拆分已由 cf60a3f 落地，但**纪律没有落地**：同形面可再生、
对账表自己漏报、文档零提示。本笔把三处补齐。
① 机器判据（新增 scripts/check-dep-edges.sh + make deps + CI 作业）
   纯判据包（storage）的生产依赖面与测试依赖面都不得出现数据库驱动；
   go list 跑不起来同样判红（判据跑不起来不许报绿）。
   反向验证：往 storage 注入 import _ "modernc.org/sqlite" ⇒ 判红退出 1。
② 判据面盲区（站点生成器）
   listDiskPackages 原来只扫顶层目录 ⇒ 嵌套子包（storage/sqlitestore）
   对它隐形 ⇒「README 包表 ⇄ 磁盘目录」那张对账表自己在漏报。
   改为递归下钻；自测 13 → 17 条；反向验证：去掉递归 ⇒ 3 条判红。
③ 选型红线（#12）
   README「SQLite 驱动名约束」+ sqliteadapter 包文档：驱动名 "sqlite"
   是进程级全局注册表，同名第二次注册 init 即 panic；给出去路
   （只要内存面就只 import storage）与排查线索。
另：README「包」表补 adjudicate 与 storage/sqlitestore（对账 1 处漂移 → 0 处）；
触驱动的测试迁到绑定包（storage 的测试依赖面也归零），新包补判据——三面齐备 /
空路径 fail-fast / **直接实现 storage.JointCommitter**（只给 AsJoint 转发器时
runtime 装配的能力断言恒 false ⇒ 静默落回两步提交路径）；新增 ADR-0007 + 索引。
本地校验：make check 全绿（vet + 全量测试 + 依赖面门禁）；site build 31 页全过。

- 杂务(release)：补 v0.6.1 版本段（tag 已打）+ 站点生成物跟平

v0.6.1 tag 已打但 CHANGELOG.md 缺该版本段 ⇒ CI「CHANGELOG 同步校验」判红；
cf60a3f 的 storage 拆分改了包表 ⇒ 站点「机器事实」页与 llms.txt 的行数快照失效 ⇒
CI「站点构建」判红。两条都是生成物滞后，按纪律重跑生成器跟平（未手改生成物）：
- CHANGELOG.md（家族工具 gen_changelogs.py，10 个版本段）
- site/src/reference/{packages,releases}.md、site/src/.vuepress/public/llms.txt
本地校验：gen_changelogs.py --check ⇒ 覆盖完整；gen_reference_pages.mjs --check ⇒
OK：13 个生成产物与仓库事实同步；check:links ⇒ 29 个页面全过。


- 格式：收掉 main 上既存的 gofmt 漂移（7 个文件 / 10 行，零行为变化）

这些漂移从初版提交起就在（CI 只跑 vet，不跑 gofmt ⇒ 一直漏过）：
注释缩进（`//（...` → `// (...`）与结构体字段对齐。纯格式，无行为变化。
本机校验：go build ./... 与 go vet ./... 全绿；gofmt -l 全仓为空。


- 测试(pgstore,cluster,storage)：#9 判据收口——PG 一轮四事件装配端到端 + 反向原子性（两侧形态）

#9 的验收判据两条：① 原子性直证（联合提交失败 ⇒ 事件行零落）；② Joint 装配
端到端（一轮四事件）。核验发现两处缺口：① 只证了「快照 CAS 先失败」一个
方向（另一半「事件面失败 ⇒ 快照行不落」两侧都缺）；② 「一轮四事件」只有
SQLite 形态有断言，**PG 侧完全空白** ⇒ cluster 走联合提交这条路径无任何
断言保护（哪天静默落回两步路径，没有用例会红）。
① 反向原子性（两侧形态各一条）：注入一个不可序列化的 payload（函数值）⇒
   事件面必失败 ⇒ 断言快照行**读不出来**且事件行零落。
   用例：storage/sqlitestore/joint_test.go、pgstore/joint_test.go。
② PG 侧一轮四事件（装配端到端）：cluster 跑一轮（两轮：请求工具 + 终答）
   ⇒ 断言事件面里 2×round_start + tool_call + session_state。
   用例：cluster/pg_cluster_test.go（真 PG）。
本机实跑：真 PostgreSQL 16（docker 容器 gak-cluster-pg）下 pgstore 与
cluster 全绿；make check 全绿；site build 33 页。ADR-0008 补记：两条判据
现在两侧形态都齐。


## [v0.6.1] — 2026-11-23

### 重构(storage)：storage 纯化拆分——sqlite.go 移 storage/sqlitestore（modernc 驱动边不进纯化包；bianque 双 driver 注册 panic 实弹）+ *SQLite 补 CommitWithEvents 转发（批662 assemble 能力断言恒 false 缺口）+ 检测回归钉

- cf60a3f

- 文档(changelog)：补 v0.6.0 版本段（tag 已打，生成器对账）+ 站点 releases 追平

## [v0.6.0] — 2026-11-23

### 新增(chat)：流式增量回调 OnDelta + agentloop content_delta 事件

- chat：Delta{Kind,Text} + 词表 DeltaKindText/Reasoning + ChatRequest.OnDelta
  （可选回调；非流式实现可不调，nil 语义同缺省，响应语义不变）
- agentloop：EventContentDelta="agent.content_delta"；drive 在 Emitter 非 nil
  时挂 OnDelta 逐片发事件（kind/text 原样、保序），无观测面零开销
- 测试：有观测面逐片断言（含 reasoning kind）+ 无观测面不挂回调
- 顺带 gofmt 修 main 既有漂移（文件头注释缩进 + 工具回合块缩进）
- 站点生成页随 API 追平（packages.md/llms.txt）
* docs(changelog): 补 v0.5.1 版本段（tag 已打，生成器对账缺段）+ 站点 releases 追平

## [v0.5.1] — 2026-11-23

### 新增(adjudicate)：逐项观测钩子 Observer + ErrNotUncertain 并发分类

* feat(adjudicate): 逐项观测钩子 Observer + ErrNotUncertain 并发分类（#1 增强，宿主收编前置）
提出方 argus 收编 effect.Reconciler 的两处前置（oekit 侧对等语义已实证）：
- WithObserver：每项结算后同步回调 Observation{Item,Event,Resolution,
  Outcome,Err}——宿主接自己的 obs/日志面（观测分布/告警/结构化日志），Loop
  保持零日志零指标纯库纪律。事件词表 settled/skipped/deferred/failed。
- ErrNotUncertain → Skipped 分类（不进错误面）：并发对账时另一对账者/人工
  先落结论不是故障——否则每个可重试 Key 每周期刷失败告警（argus 生产实证
  语义，v0.5.0 漏搬）。观测面带 sentinel 可辨。
- ReconcileOnce 项间 ctx 取消检查：中止并返回 ctx 错误（已结算 Stats 保留）。
测试 +3：observer 三事件面（settled 带 Resolution/Outcome、skipped Err=nil、
deferred 带错）/ErrNotUncertain 计 skipped 且零错误返回/ctx 取消中止。
* docs(changelog): 补 v0.5.0 版本段（tag 已打，生成器对账缺段）
* feat(adjudicate): WithGrace 接受显式 0（即时对账/测试形态，负值仍忽略）+测试
* docs(site): 生成页追平 adjudicate Observer 增强后的生产行数

### 重构(agentloop)：StatusAwaitingApproval 对齐 kernel contract 既有词表（StatusWaitingApproval=waiting_approval Open 态，同义异名统一）

- 646fff2

## [v0.5.0] — 2026-11-23

### 新增(adjudicate)：副作用未知态周期裁决框架（#1）

kernel 判据把「结果未知」的 Key 硬阻塞（再动即重复施加），pipeline 分
类出 KindUncertain——但 uncertain 之后没有下文。本包把「证据回查→三态
判定→落裁决」变成机制（提出方 argus internal/effect 生产实证，多版本
迭代在役；domain 裁决器留宿主，本包零业务词）：
- Source 接口：枚举未知态 Key（kernel Store 契约只有 Mark/Resolve 无
  枚举——枚举是宿主存储面的事，AGENTS 边界纪律不另写判据）
- grace 静置窗（DefaultGrace 5m）：给施加方「失败→标未知→释放」窗口，
  避免与在途动作抢判；batch 上限（DefaultBatch 50）
- Router 裁决分发：按声明顺序第一个「认识」的生效；error 透传=判据不足
  本轮不裁决（判据不足≠未生效——把「查不到」当「没生效」放行就是二次
  施加入口）；全不认识=Skipped 留痕绝不猜
- Loop.ReconcileOnce 无副作用单轮（周期由宿主 ticker 驱动，不起 goroutine），
  单行失败不阻断；Stats 积压/裁决分布可观测
- 落裁决走 kernel Runner.Reconcile（ForceRetryable/重放语义归 kernel，
  本仓不发明第二套判据——AGENTS 红线）；oekit/pkg/errors 单源不混 stdlib
测试七组（storage.NewMem 契约实现 + 合成 Source/Resolver）：已生效记完成
后 Acquire 重放取既有结果/safe 未生效释放重授予（资源栅栏 TTL 正交实证）/
无人认识跳过不改态/判据不足 defer 且 Key 原样/grace·batch 参数如实透传/
装配期 fail-fast/Router 顺序与 error 短路口径。
* docs(site): 生成页同步——adjudicate 包入站点事实面

### 新增(pgstore,cluster)：联合提交面 PG 形态——cluster worker 事件随快照单事务（part of #9；pgEmitter 落库职责并入联合提交，转发语义不变）

- 37d526f

### 新增(storage,agentloop)：联合提交面——事件行与快照行同生共死（fixes #2 主体：孤儿事件/终态丢失/恢复重复三窗口在 SQLite 形态结构闭合；Joint 模式自动装配）

- c0eade2

### 新增(agentloop)：审批闸异步挂起/恢复——三态决策闸+awaiting 快照+Approve 续跑（fixes #4；780baa3 同步闸+本笔异步形态=完整闭环）

- 99160ce

### 新增(agentloop,pipeline)：工具执行前人工审批闸第一切片（part of #4，同步闸：NeedsApproval 声明+闸拒绝回喂+fail-closed）

- 780baa3

### 新增(agentloop)：收尾提示词宿主注入 + 事件发射失败可观测（fixes #3, fixes #2 可观测面）

- 8c24915

### 新增(site)：补齐参考面（CHANGELOG / ADR / llms.txt）+ 导航补本站 llms.txt 与决策记录

- e7b087c

### 新增(site)：主导航统一成 kernel 形状 + 补参考页（机器事实 / 门禁体系 / 坑速查）

- 33622fd

### 修复(agentloop)：approval.go 补 commit 新签名缺的 res 实参（99160ce 改签名漏改调用点，main 编译红）

- 108c1a8

- 杂务(site)：跟平生成物（agentloop 生产行数随 #2/#3 变更）

8c24915 改了 agentloop/loop.go，生产行数 333 → 359，机器事实页与 llms.txt
的行数快照随之失效 ⇒ CI「生成页同步校验」判红（site 作业 failure / exit 1）。
本提交只重新生成这两个产物，未手改生成物：
- site/src/reference/packages.md
- site/src/.vuepress/public/llms.txt
本地校验：gen_reference_pages.mjs --check → OK：13 个生成产物与仓库事实同步；
npm run build → 自测 + 链接门禁（29 页）+ vuepress 构建（30 页）全绿。


- 文档(agents)：会话操作纪律——腐化病防线（报成功≠安全须核盘/单调用块/照抄已验证源/渗盘即洗，bianque 批656 渗盘实录移植）

- 格式(site)：站点三态配色（白 / 暗 / 自动）+ 对齐 kernel 视觉语言 + 首页配套链接行

runtime 站此前跑的是 VuePress 默认调色板（绿品牌色），与 kernel 站那套 GitHub 风
不是同一种视觉语言 ⇒ 读者在两站之间来回跳，会读成「这是另一个站」。
改动：
- 新增 styles/index.scss：与 kernel 站逐值对齐的两套配色板
  （亮 = GitHub Light 官方值，暗 = kernel 迁站前那套深色），外加 hero /
  特性卡 / 首页胶囊行的样式；品牌辅色在亮色下压深一档（#58a6ff 在白底上
  对比度不足）。
- 新增 components/ThemeModeSwitch.vue：用 VuePress 的公开别名机制
  （app.pluginApi.hooks.alias）替换主题自带的 VPToggleColorModeButton，
  给出「跟随系统 / 亮色 / 暗色」三态入口。接的是主题**同一份**存储
  （localStorage['vuepress-color-scheme']），不是另造一套配色逻辑。
  为什么必须覆盖：VuePress 2 的原生开关只有两态（亮 ⇄ 暗），
  「跟随系统」只是**首次访问**时的取值来源，用户手动切过之后就再也回不到。
- config.ts：colorMode 'auto' + colorModeSwitch true；别名覆盖的 plugins；
  顶栏加「AI 直读」下拉（站群配套链接，与 kernel 站同一入口同一标题）；
  theme-color 改为跟随系统明暗（固定一个值总有一半模式对不上）。
- README.md：首页加压轴横幅 / 安装条 / 配套链接胶囊行（正文链接按本仓
  链接门禁的纪律自带 base 前缀——原生 <a> 不加工 base，子路径部署下 404）。
验证：npm run build 全绿（含站点内部链接门禁：18 个页面）；浏览器实测三态
往返（auto → light → dark）与 ArchDiagram 自身的 --ad-* 配色同步切换。


## [v0.4.2] — 2026-11-23

- 格式(site)：架构图按 goagent-kernel 站视觉口径重绘（分层卡片 + 单向箭头 + 图注）

原图（手绘 SVG 组件）与 kernel 站不是同一套视觉语言，且窄视口会被裁：
- 半透明彩色层带 + 辉光滤镜 + 绿/蓝/紫/灰四色，与 kernel 站的「深色 GitHub 风」
  （扁平方卡 / 1.5px 细箭头 / #0d1117 三层底）分属两套语言——同一矩阵的两站图长得不一样。
- 层带用 fill-opacity 0.055，文字压在半透明色块上，暗色下对比度不稳。
- 连线是长贝塞尔曲线（observe → 事件 Sink 横穿整张图），读图时抓不住走向。
- 右侧内容在窄视口被裁，且没有图注说明怎么读。
改为 kernel 站同款语法：
- 层带改「左标签列 + 卡片网格」：宿主 / runtime / kernel / 上游四层，层名带色
  （runtime 蓝 #58a6ff、kernel 紫 #a371f7、宿主灰、上游更淡）。
- 卡片扁平化（rx=10、1.2px 描边），agentloop 用蓝描边点出核心；宿主侧四张卡
  用更外一层的底色（#1c2330），与 kernel 站「外框层级」一致。
- 箭头只留三条层间流向 + 一条「模板装配 → agentloop」，全部 1.5px 细线 + 三角箭头；
  每条层间流向带一行说明（三个面 / 只依赖契约面 / 上游只给原语）。
- 补图注（居中 12.5px）。暗色逐值对齐 kernel 取色板，亮色给同构浅色一套——
  runtime 站跑的是 VuePress 默认主题，它的 --vp-c-* 是默认调色板（绿品牌色），
  与 kernel 那套深色不是同一份真相，直接引用会把图染成绿色。
同步改 architecture.md 的「读图要点」：原文描述的是旧图「箭头向上/向下」两种语义，
新图只有向下一种方向 ⇒ 文字必须跟着改，否则文档与图对不上。
零行为变化：仅站点组件与站点文案，go 代码未动。


## [v0.4.1] — 2026-11-23

### 修复(site)：正文链接补 base 前缀（子路径部署下的 404）+ 内部链接门禁

实录：站点首页「接下来」三条链接（五分钟跑起来 / 架构总览 / 核心概念）点开全是 404。
根因：站点部署在**子路径**（base = '/goagent-runtime/'），而 markdown 里的链接被
markdown-it 输出成**原生 <a href>** —— 框架不加工它 ⇒ 写 '/guide/quickstart.html'
时浏览器解析成 https://yi-nology.github.io/guide/quickstart.html（少一层前缀）⇒ 404。
导航 / 侧栏 / hero 按钮却正常：它们是**路由链接**，框架运行时会给它们加 base。
⇒ 两类链接语义不同，不能同判。
修法：
- 17 处正文链接补 base 前缀（guide 5 处 / packages 10 处 / templates 1 处 / …）。
- 新增 site/scripts/check-links.mjs（失败形态是变红）：
  · 正文链接必须自带 base，且目标页面必须存在；
  · 路由链接（frontmatter 的 link: 与 config.ts 的 nav/sidebar）必须是纯路由路径
    （以 / 开头、不含 base），否则框架会加两次 base；
  · base 解析不到即判红（判据跑不起来不许报绿）。
- 接线：site build 前置该门禁（Pages 部署因此不可能再发出 404 链接）；ci.yml 新增
  site-links 作业（纯 node 内置模块，不依赖 npm install）。
反向验证：修复前门禁报红 17 处；注入 1 处裸根相对链接 ⇒ 红（exit 1）⇒ 还原 ⇒ 绿。
产物级校验：本地 build 19 页、654 条内部链接，全部带 base 且在 dist 里有对应文件。

- 文档(agents)：补站点内部链接纪律——两类链接语义不同，不能同判

站点部署在子路径（base=/goagent-runtime/）：正文 markdown 链接是原生 <a href>，框架不加工
⇒ 写 '/guide/x.html' 就是 404；而导航/hero 是路由链接，框架运行时会给它们加 base ⇒ 写法相反
（必须是以 / 开头、不含 base 的纯路由路径）。
判据脚本 site/scripts/check-links.mjs 已前置到 site build 并接进 ci.yml；这里把口径写进仓
纪律，避免下一个改站点的人重犯（2026-11-23 实录：首页「接下来」三条链接全 404）。


## [v0.4.0] — 2026-11-23

- feat(cluster)：多副本高可用模板（PG + worker 池）+ 业务幂等键接缝

## cluster 模板（新增包 cluster/）
多副本共享一个 PostgreSQL：任一副本可接单可执行；同一会话在集群内**有且只有一个副本在执行**（认领 + 租约 + 接管代次，走 kernel taskboard 判据）；副本崩了由别的副本接管；结果经 PG 事件面跨副本回传（不另造结果表）。
- 判据全部来自 kernel（taskboard 抢占/租约/接管代次、sideeffect 幂等闸、roundguard 预算、eventbus 事件面），本仓只做接线，不另写第二套。
- 任务模型：一个任务 = 一次待执行的会话；任务 ID = 会话 ID；taskboard.Task.Title 承载本次输入；同一会话再次投递 = 下一轮（终态任务重开；进行中投递返回 taskboard.ErrTaken）。
- pgstore 补 Submit 投递面（宿主面，非 kernel 判据面）：新 id 插入、终态重开（清租约不重置 fence）、进行中 ErrTaken、已排队幂等。
- worker 池每 worker 独占一个 agentloop.Loop（Loop 的快照序号是进程内单调游标，共用即串扰）。
- 可认领判据用 kernel 单点函数 taskboard.LeaseHeld：终态不可领、活持有不可领、**租约已过期的 claimed 可接管**（否则崩溃副本的任务永久占用）。
## pipeline 业务幂等键接缝（新增 Tool.IdempotencyKey）
默认幂等键是编排侧铸造的 toolCallID——模型重放同一请求时通常生成新 ID（供应商不保证 tool_call_id 跨生成稳定）⇒ 闸认不出是同一次动作。宿主可按业务语义给出稳定键（订单号等），声明后跨副本接管重跑不会重复施加副作用（结构性保证）。不声明时行为逐字不变。
## 证据（真 PostgreSQL 集成用例）
- 投递 → worker 执行 → 结果经事件面回传；
- 两个独立副本抢同一会话 ⇒ 工具只被施加一次；
- 副本领了任务却不收场（模拟 SIGKILL）⇒ 租约到期后另一副本接管，已施加的副作用不再施加。
CI integration job 新增 cluster 一档（真 PostgreSQL service container）；无库时用例显式 skip，不伪造结果。
## 口径
README / AGENTS.md / 站点去掉「cluster 尚未提供」「不保证所有机制已组成高可用 Runtime」的自白，改为能力 + 前提 + 证据的正面陈述；删掉已被 VuePress 站取代的旧单页 docs/index.html。

- docs(site)：架构旗舰图换手绘 SVG 组件 + Mermaid 全站自定义主题

- 新组件 ArchDiagram（首页 + 架构页共用）：分层色带（宿主绿 / runtime 蓝 / kernel 紫 / 上游灰）、agentloop 发光高亮、圆角卡片容器、明暗双主题 CSS 变量驱动。
- 其余 mermaid 图统一 base 自定义主题：节点/连线/字色按站点设计语言（暗色蓝边深底、亮色蓝边浅底），治默认配色的廉价感。
- 底部行节点降号防文字溢出。

- docs(site)：Mermaid 图主题跟随站点暗/亮模式 + 卡片化样式

- 暗色用 mermaid dark 主题、亮色用 neutral（治默认浅黄主题在暗色站发灰发白）；
  监听 html data-theme 变化自动重渲染。
- 图容器卡片化：圆角/边框/阴影，明暗两套配色。
- svg max-width:100% + height:auto，手机端不再溢出（本问题来自手机截图反馈）。
- 所有图共用一个组件，一处修改全站生效。

- docs(site)：站点重建为 VuePress 2——多图 + 依赖与调用关系 + 小白友好

- 16 页文档站（site/）：指南（入门/上手/架构/概念）、8 个包参考、模板选型、中断恢复 walkthrough、贡献指南
- 图表全用 mermaid：分层架构图、全链路时序图、包依赖图、恢复流程图、装配时序图、决策树等 20+ 张；内置 Mermaid 组件带全局串行渲染队列（mermaid.render 不支持并发，并发/重 id 会让图空白或错位）
- GitHub Actions 自动构建部署（pages.yml），Pages 切 workflow 模式
- 删除旧的单页 docs/index.html

- docs(readme)：挂 GitHub Pages 站点链接
- docs：GitHub Pages 站点首页

- 格式(site)：架构图手机端三处根因 —— 居中溢出左端不可达 / 720px 下字号过小挤叠 / 无滑动提示

## [v0.3.0] — 2026-11-22

- feat：收编三个演示与容器后端参考实现（kernel v0.68.0 迁出）

- examples/reference-runtime、examples/worker-runtime：编排链路/worker 生命
  周期演示（package main，宿主抄的接线样板）
- containerbackend/：backend 契约的 Docker Engine / Kubernetes Job 参考实现
  （顶层库包，v0.2.0 的 backend 模板与将来的 cluster 执行面要用）
- networkpolicy_matrix_test.go：kernel faultmatrix 行十四的声明面判据随迁
  （TestNetworkPolicyDeclarationFailClosed，判据逐字未变）
- 对 kernel 的 import 保持契约面（backend/coord/worker/taskboard 等）


## [v0.2.0] — 2026-11-22

- feat：收编 pgstore 与 sqliteadapter 参考实现（自 goagent-kernel 迁入）

边界迁移第二批：kernel 的存储参考实现归位到装配层——runtime 本来就要
装配驱动（kernel 的「内核包不拖驱动」门禁正是为此而设），参考实现住这里
才是它的家。
- pgstore/：PostgreSQL 11 面统一门面 + 控制面 + SIGKILL 故障恢复 e2e
  （原 kernel examples/pgstore，42 文件）
- sqliteadapter/：SQLite WAL 11 面统一门面（原 kernel examples/sqliteadapter，
  46 文件）
- storage/ 的 SQLite 门面改指本仓包（不再 import kernel/examples）
- 对 kernel 的 import 保持契约面（checkpoint/controlplane/eventbus/
  sideeffect/sidetest/taskboard/tenant）——判据本体单源归 kernel
- go.mod：kernel v0.63.0 → v0.66.1（拿到 ForceReleaseAtomic 原子接缝）
  + pgx/v5 提为直接依赖
- CI 新增 integration job（postgres:16 service，跑 pgstore 的共享契约
  套件 + e2e，硬失败无环境开洞）
- 全量测试绿（PG 用例无 DSN 显式 skip）


## [v0.1.0] — 2026-11-21

- goagent-runtime v0.1.0：goagent-kernel 的 Agent 运行时装配层

- chat：供应商中立模型窄接口（唯一模型接缝，不 import 任何 LLM SDK）
- pipeline：工具副作用施加管线（toolCallID 幂等键 / 会话资源互斥 / 重试安全性显式声明）
- agentloop：可恢复回合循环（预算守卫调用前判定 / 检查点落历史 / 不完整历史 fail-closed）
- storage：存储装配面（内存判据移植自 kernel 参考运行时；SQLite 复用 kernel sqliteadapter）
- runtime：embedded / standalone 两模板；cluster 待 kernel 两项 P0 修复后提供
- observe：eventbus → 宿主回调
判据不另写一套：内存与 SQLite 副作用闸均跑 kernel sidetest 共享契约套件；
恢复语义由端到端用例钉住（恢复重放不重复施加，施加次数恒为 1）。
