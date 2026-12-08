#!/usr/bin/env bash
# PG 契约本地复跑入口（issue #136）。
#
# 为什么要有这个脚本：pgstore/README.md 与用例的 skip 信息曾指着 5 个本仓
# **不存在**的入口 ⇒ PG 判据的本地复跑路径不可达。本脚本把 CI 的 integration
# 作业（postgres service container + 两步 go test）搬成本地形态：起库 → 真跑
# → 拆库。
#
# 纪律（与 k8s-e2e / osb-e2e 同一条）：真 PG 的数据面行为没有替身可证 ⇒
# 缺 docker **明确报错退出**，不静默跳过；跑完默认拆库。
#
# 已有实例不想被 docker 接管：先 export GAK_PGREF_DSN=… ⇒ 直接用它。
set -uo pipefail

cd "$(dirname "$0")/.."

IMAGE=${PG_INTEGRATION_IMAGE:-postgres:16-alpine}
PORT=${PG_INTEGRATION_PORT:-55432}
DB=${PG_INTEGRATION_DB:-gakref}
CONTAINER=${PG_INTEGRATION_CONTAINER:-gak-pg-integration}

# go 命令一律 GOWORK=off：仓外若还套一层 go.work（多仓共置的开发目录），
# workspace 模式会把本仓的模块图换成 workspace 的 ⇒ 判的就不再是本仓。
export GOWORK=off

DSN=${GAK_PGREF_DSN:-}

if [ -n "${DSN}" ]; then
  echo "▸ 用已有 GAK_PGREF_DSN（不接管 docker）：${DSN}"
else
  command -v docker >/dev/null 2>&1 || {
    echo "docker 未安装：PG 契约复跑要起真 PostgreSQL（数据面行为没有替身可证）。"
    echo "替代：自己起一个 PG，然后 export GAK_PGREF_DSN=postgres://… 再跑本目标。"
    exit 1
  }
  echo "▸ 起 PostgreSQL（${IMAGE}，容器 ${CONTAINER}，宿主端口 ${PORT}）"
  docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true
  if ! docker run -d --name "${CONTAINER}" \
      -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB="${DB}" \
      -p "${PORT}:5432" "${IMAGE}" >/dev/null; then
    echo "起 PostgreSQL 容器失败（宿主端口 ${PORT} 被占？换 PG_INTEGRATION_PORT 再试）。"
    exit 1
  fi
  cleanup() { docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true; }
  trap cleanup EXIT
  echo "▸ 等库就绪（最多 60s）"
  ready=0
  for i in $(seq 1 60); do
    if docker exec "${CONTAINER}" pg_isready -U postgres -d "${DB}" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "${ready}" -ne 1 ]; then
    echo "PostgreSQL 60s 内没就绪，容器日志："
    docker logs "${CONTAINER}" 2>&1 | tail -20
    exit 1
  fi
  DSN="postgres://postgres:postgres@localhost:${PORT}/${DB}?sslmode=disable"
fi

echo "▸ 跑 PG 契约套件（pgstore：共享契约套件 + SIGKILL 故障恢复 e2e）"
GAK_PGREF_DSN="${DSN}" CGO_ENABLED=0 go test ./pgstore/ -count=1 -timeout 15m || {
  echo "PG 契约套件未通过（见上方输出）"
  exit 1
}

echo "▸ 跑 cluster 高可用集成（真 PG：双副本抢占 / 崩溃接管不重复施加）"
GAK_PGREF_DSN="${DSN}" CGO_ENABLED=0 go test ./cluster/ -count=1 -timeout 15m || {
  echo "cluster 高可用集成未通过（见上方输出）"
  exit 1
}

echo "PG 契约本地复跑 ✓（pgstore 契约套件 + cluster 高可用集成全绿）"
