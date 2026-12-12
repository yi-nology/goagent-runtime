.PHONY: check test vet errcheck build demo deps race artifact-s3-e2e integration k8s-e2e osb-e2e

check: vet errcheck test deps

vet:
	go vet ./...

# 错误返回值未接门禁（runtime#228）：「返回值未接」曾让 statemachine.
# MustTransition 的非法迁移静默放行——errcheck 是它的本职。
#
# 忽略清单只放「接了也没人处置」的惯用收尾（Close/RemoveAll/写缓冲），
# 不放宽真正的判定/迁移/落库错误。改动判定面写点时若有新形态被误伤，
# 先想清楚错误该不该接，再决定是否进忽略清单。
ERRCHECK_VERSION ?= v1.30.0
ERRCHECK_IGNORE  ?= 'Close|RemoveAll|Fprint|Fprintf|WriteString|Write'
errcheck:
	go run github.com/kisielk/errcheck@$(ERRCHECK_VERSION) -ignore $(ERRCHECK_IGNORE) ./...

test:
	go test ./... -count=1 -timeout 120s

# 竞态门禁：并发面（快照序号、事件缓冲、共享 map）必须过竞态检测。
#
# ★ -race 在 Linux 上**强制要求 cgo**（CGO_ENABLED=0 会直接报
#   「-race requires cgo」）⇒ 这里显式写 CGO_ENABLED=1，别让全局开关
#   把它关掉（那会让本机绿、CI 红的最难查形态）。
#
# 为什么单独一个目标而不是 test 里带 -race：PG 判据套件在 -race 下慢得多，
# 且竞态判据要能**单独复跑**（怀疑竞态时先跑这一条）。
race:
	CGO_ENABLED=1 go test -race ./... -count=1 -timeout 600s

build:
	CGO_ENABLED=0 go build ./...

# 依赖面门禁：纯判据包不得链数据库驱动（issue #10）——
# 驱动边只许待在绑定包（如 storage/sqlitestore），不许进 storage 这类纯判据包。
deps:
	bash scripts/check-dep-edges.sh

demo:
	CGO_ENABLED=0 go run ./examples/embedded-demo
	CGO_ENABLED=0 go run ./examples/standalone-demo

# ── PG 契约本地复跑（issue #136）──────────────────────────────────────────
#
# 为什么补这个目标：pgstore/README.md 与用例的 skip 信息曾指着 5 个本仓
# **不存在**的入口（make integration / examples/docker-compose.yml /
# examples/pgstore / cmd/pgsmoke / CI 的 integration-pg 作业）⇒ PG 契约的
# 本地复跑路径不可达（宿主只能自己猜 DSN 拼命令）。
#
# 本目标把 CI 的 integration 作业（postgres service container + 两步 go test）
# 搬成本地形态：起库 → 真跑 → 拆库。缺 docker **明确报错退出**，不静默跳过
# （与 k8s-e2e / osb-e2e 同一条纪律：真 PG 的数据面行为没有替身可证）。
#
# 已有实例不想被 docker 接管：先 export GAK_PGREF_DSN=… ⇒ 直接用它。
integration:
	bash scripts/run-pg-integration.sh

# ── K8s 出站禁网真集群验收（issue #418 的判据体随边界迁移到本仓）──────────
#
# 为什么不在 check 里：它要一台**真的实现了 NetworkPolicy 的集群**——数据面
# 行为没有任何替身可证（httptest 替不出「apiserver 接受策略 ≠ 数据面生效」）。
# check 必须在任何机器上一条命令可跑 ⇒ 这条不进 check；CI 侧同样不进：起集群 +
# 装 Calico 要拉镜像，抖动会连带把别的门禁染红。
#
# 判据本体在 containerbackend/k8sjob_realcluster_test.go：同一台集群、**同一条**
# 探针脚本、**同一个**目标，只在「有没有禁网策略」这一个变量上不同（对照 Pod
# 必须连上、禁网作业必须连不上）⇒ 结论不会被「探针压根不通」冒充。
#
# 这条入口随判据体一起从 goagent-kernel 迁到本仓（那边 examples/ 已整体迁出，
# 留下的目标指向已删除的路径 ⇒ **验收路径一度不可复跑**；kernel 侧已撤掉那个
# 悬空目标，登记面（owner 指向本仓）见 kernel 的 docs/acceptance-paths.yaml）。
#
# 缺 docker / kind / kubectl 任一样都**明确报错退出**，不静默跳过。
# 跑完默认拆集群（K8S_E2E_KEEP=1 保留）。
#
# 复用已有集群：给齐 GAK_K8S_E2E_* 六个环境变量后直接跑
#   go test ./containerbackend/ -run '^TestK8sRealCluster' -v -count=1
K8S_E2E_CLUSTER ?= gak-e2e
K8S_E2E_NS ?= gak-e2e
K8S_E2E_PROBE_IMAGE ?= gak-egress-probe:local
K8S_E2E_CALICO_VERSION ?= v3.30.3
K8S_E2E_NODE_IMAGE ?= kindest/node:v1.31.0
K8S_E2E_WORKDIR ?= $(or $(TMPDIR),/tmp)/goagent-runtime-k8s-e2e
K8S_E2E_KEEP ?= 0

k8s-e2e:
	@command -v docker >/dev/null 2>&1 || { \
	  echo "docker 未安装：真集群验收要起 kind 集群（数据面行为没有替身可证）。"; exit 1; }
	@command -v kind >/dev/null 2>&1 || { \
	  echo "kind 未安装：go install sigs.k8s.io/kind@latest"; exit 1; }
	@command -v kubectl >/dev/null 2>&1 || { \
	  echo "kubectl 未安装：brew install kubectl"; exit 1; }
	@mkdir -p $(K8S_E2E_WORKDIR)
	@set -e; \
	prev_ctx=$$(kubectl config current-context 2>/dev/null || true); \
	trap 'if [ "$(K8S_E2E_KEEP)" = "1" ]; then echo "▸ 保留集群 $(K8S_E2E_CLUSTER)"; else kind delete cluster --name $(K8S_E2E_CLUSTER) >/dev/null 2>&1 || true; fi; if [ -n "$$prev_ctx" ]; then kubectl config use-context "$$prev_ctx" >/dev/null 2>&1 || true; fi' EXIT; \
	echo "▸ 构建探测镜像（非 root + shell 入口点：作业 Pod 级 runAsNonRoot 必需）"; \
	docker build -q --provenance=false --sbom=false -t $(K8S_E2E_PROBE_IMAGE) -f containerbackend/e2e/Dockerfile.probe containerbackend/e2e; \
	echo "▸ 起 kind 集群 $(K8S_E2E_CLUSTER)（关自带 CNI：kindnet 不实现 NetworkPolicy）"; \
	kind create cluster --name $(K8S_E2E_CLUSTER) --image $(K8S_E2E_NODE_IMAGE) --config containerbackend/e2e/kind-cluster.yaml; \
	kind export kubeconfig --name $(K8S_E2E_CLUSTER) >/dev/null; \
	for i in $$(seq 1 90); do kubectl get nodes >/dev/null 2>&1 && break; sleep 2; done; \
	kubectl get nodes >/dev/null || { echo "apiserver 180s 内没起来（kind 集群起失败）"; exit 1; }; \
	echo "▸ 预载探测镜像进节点（本地构建，仓库里没有 ⇒ 必须预载）"; \
	kind load docker-image $(K8S_E2E_PROBE_IMAGE) --name $(K8S_E2E_CLUSTER) || exit 1; \
	echo "▸ 预载 Calico 镜像进节点（节点不能自拉时必需；预载失败不致命——节点若能访问镜像仓库，kubelet 会自拉）"; \
	node_arch=$$(docker exec $(K8S_E2E_CLUSTER)-control-plane uname -m | sed -e 's/x86_64/amd64/' -e 's/aarch64/arm64/'); \
	for img in node cni kube-controllers; do \
	  ref=calico/$$img:$(K8S_E2E_CALICO_VERSION); \
	  docker pull -q $$ref >/dev/null 2>&1 || true; \
	  if kind load docker-image $$ref --name $(K8S_E2E_CLUSTER) >/dev/null 2>&1; then \
	    echo "  已预载 $$ref（kind load）"; \
	  else \
	    echo "  kind load 失败（多架构镜像在 containerd 存储下常见）⇒ 改走单架构导出 + ctr 导入"; \
	    docker save --platform linux/$$node_arch $$ref -o $(K8S_E2E_WORKDIR)/calico-$$img.tar || exit 1; \
	    docker exec --privileged -i $(K8S_E2E_CLUSTER)-control-plane ctr --namespace=k8s.io images import --all-platforms --digests --snapshotter=overlayfs - < $(K8S_E2E_WORKDIR)/calico-$$img.tar >/dev/null || exit 1; \
	    echo "  已预载 $$ref（ctr 导入）"; \
	  fi; \
	done; \
	echo "▸ 装 Calico（NetworkPolicy 数据面）"; \
	if [ ! -s $(K8S_E2E_WORKDIR)/calico.yaml ]; then \
	  curl -fsSL --retry 3 --retry-all-errors --retry-delay 2 -o $(K8S_E2E_WORKDIR)/calico.yaml https://raw.githubusercontent.com/projectcalico/calico/$(K8S_E2E_CALICO_VERSION)/manifests/calico.yaml || { \
	    echo "拉取 Calico 清单失败（网络不通？）：https://raw.githubusercontent.com/projectcalico/calico/$(K8S_E2E_CALICO_VERSION)/manifests/calico.yaml"; exit 1; }; \
	else \
	  echo "  复用已下载的 Calico 清单 $(K8S_E2E_WORKDIR)/calico.yaml"; \
	fi; \
	kubectl apply -f $(K8S_E2E_WORKDIR)/calico.yaml; \
	kubectl wait --for=condition=Ready node --all --timeout=300s || { \
	  echo "节点没能在 300s 内 Ready ⇒ Calico 数据面没起来（节点不能自拉镜像？预载失败？）"; \
	  kubectl -n kube-system get pods -o wide 2>&1 | head -20; exit 1; }; \
	echo "▸ 节点已 Ready（NetworkPolicy 数据面生效）"; \
	echo "▸ 准备执行命名空间与凭据（SA + cluster-admin 绑定 + token + CA）"; \
	kubectl create namespace $(K8S_E2E_NS) 2>/dev/null || true; \
	kubectl -n $(K8S_E2E_NS) create serviceaccount gak-e2e 2>/dev/null || true; \
	kubectl create clusterrolebinding gak-e2e-admin --clusterrole=cluster-admin --serviceaccount=$(K8S_E2E_NS):gak-e2e 2>/dev/null || true; \
	kubectl -n $(K8S_E2E_NS) create token gak-e2e > $(K8S_E2E_WORKDIR)/token; \
	kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > $(K8S_E2E_WORKDIR)/ca.crt; \
	echo "▸ 跑真集群验收（阳性对照 / 禁网作业 / 叠加语义）"; \
	status=0; \
	GAK_K8S_E2E_ENDPOINT=$$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}') \
	GAK_K8S_E2E_TOKEN_FILE=$(K8S_E2E_WORKDIR)/token \
	GAK_K8S_E2E_CA_FILE=$(K8S_E2E_WORKDIR)/ca.crt \
	GAK_K8S_E2E_NAMESPACE=$(K8S_E2E_NS) \
	GAK_K8S_E2E_PROBE_IMAGE=$(K8S_E2E_PROBE_IMAGE) \
	GAK_K8S_E2E_JOB_IMAGE=$(K8S_E2E_PROBE_IMAGE) \
	CGO_ENABLED=0 go test ./containerbackend/ -run '^TestK8sRealCluster' -v -count=1 -timeout 20m || status=1; \
	if [ $$status -ne 0 ]; then echo "K8s 出站禁网真集群验收未通过（见上方输出）"; exit 1; fi; \
	echo "K8s 出站禁网真集群验收 ✓（阳性对照连上 / 禁网作业连不上 / 叠加语义拒绝创建）"

# ── OpenSandbox 真服务验收（第三份参考实现的线上契约判据）────────────────
#
# 数据面/字节面形态（执行流 NDJSON 帧、端点应答、argv 形态、策略读回）没有
# 替身可证——httptest 假服务只能证自家映射自洽，证不了「真服务发的字节长这样」。
# 实测抓过两处 spec 与实现的差异（NDJSON 帧、端点可无 scheme/headers），
# 故这条入口是判据不是演示。
#
# 登记面（owner 指向本仓）见 kernel 的 docs/acceptance-paths.yaml（issue #483
# 同一条纪律）；证据文件 OPEN-SANDBOX-WIRE-20261129.md 随登记面留在内核仓。
#
# 前置：一台真 OpenSandbox 服务端（Docker runtime；uvx opensandbox-server
# --config ...，execd_image 需 release-1.2.x+——v1.1.0 拒 argv 形态）。缺任一
# 样**明确报错退出**，不静默跳过。
#
# 复跑（服务端已在跑时）：
#   GAK_OSB_E2E_ENDPOINT=http://127.0.0.1:8080 GAK_OSB_E2E_API_KEY=<key> make osb-e2e
osb-e2e:
	@command -v go >/dev/null 2>&1 || { echo "go 未安装"; exit 1; }
	@test -n "$$GAK_OSB_E2E_ENDPOINT" || { \
	  echo "缺 GAK_OSB_E2E_ENDPOINT：OpenSandbox 服务端地址（如 http://127.0.0.1:8080）。"; \
	  echo "起服务：uvx opensandbox-server init-config /tmp/osb.toml --example docker && uvx opensandbox-server --config /tmp/osb.toml"; exit 1; }
	@test -n "$$GAK_OSB_E2E_API_KEY" || { echo "缺 GAK_OSB_E2E_API_KEY（服务端 [server].api_key）"; exit 1; }
	@echo "▸ 跑 OpenSandbox 真服务验收（金线 / 非零退出 / 禁网下发读回）"
	GAK_OSB_E2E_ENDPOINT=$$GAK_OSB_E2E_ENDPOINT GAK_OSB_E2E_API_KEY=$$GAK_OSB_E2E_API_KEY \
		go test ./containerbackend/ -run '^TestOpenSandboxRealServer' -v -count=1 -timeout 20m || { \
	  echo "OpenSandbox 真服务验收未通过（见上方输出）"; exit 1; }
	@echo "OpenSandbox 真服务验收 ✓（线上契约三面对齐）"

# ── 对象存储真服务验收（产物存储 SPI 的线上契约）─────────────────────────
#
# 条件创建（If-None-Match: * 的 412）、内容寻址、分页列举这些线上语义没有
# 替身可证——内存假服务只能证自家映射自洽。入口用真 minio server 起一个
# 本地端点，把同一份 artifactstoretest 契约套件再跑一遍。
#
# 不进 check：需要真服务（与 k8s-e2e / osb-e2e 同一条纪律——check 必须在
# 任何机器上一条命令可跑）。CI 的 artifact-s3 作业只做 build/vet/单测；
# 真服务验收由本目标在装好 minio 的机器上执行。
#
# 前置：`minio` 在 PATH，或用 MINIO=/path/to/minio 指定；缺了**明确报错**。
MINIO ?= minio
S3_E2E_PORT ?= 19000
artifact-s3-e2e:
	@command -v $(MINIO) >/dev/null 2>&1 || { \
	  echo "$(MINIO) 未找到：对象存储真服务验收需要 minio server（brew install minio 或 go install github.com/minio/minio@latest）。"; exit 1; }
	@set -e; \
	dir=$$(mktemp -d); \
	log=$$dir/minio.log; \
	MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin \
	  $(MINIO) server --address 127.0.0.1:$(S3_E2E_PORT) $$dir/data >$$log 2>&1 & \
	pid=$$!; \
	trap 'kill $$pid >/dev/null 2>&1 || true; wait $$pid 2>/dev/null || true; rm -rf $$dir' EXIT; \
	for i in $$(seq 1 60); do \
	  if curl -sf -o /dev/null "http://127.0.0.1:$(S3_E2E_PORT)/minio/health/live"; then break; fi; \
	  sleep 1; \
	done; \
	curl -sf -o /dev/null "http://127.0.0.1:$(S3_E2E_PORT)/minio/health/live" || { echo "minio 60s 内没起来："; cat $$log; exit 1; }; \
	echo "▸ 跑对象存储契约套件（真 minio @ 127.0.0.1:$(S3_E2E_PORT)）"; \
	cd artifactstore/s3 && \
	GAK_ARTIFACT_S3_ENDPOINT="http://127.0.0.1:$(S3_E2E_PORT)" \
	GAK_ARTIFACT_S3_ACCESS_KEY=minioadmin \
	GAK_ARTIFACT_S3_SECRET_KEY=minioadmin \
	go test ./... -run '^TestContract' -v -count=1 -timeout 5m
	@echo "对象存储真服务验收 ✓（同一份 artifactstoretest 套件第二遍全绿）"
