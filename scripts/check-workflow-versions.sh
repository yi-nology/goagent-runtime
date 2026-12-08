#!/usr/bin/env bash
# workflow 版本卫生门禁：全仓 workflow 的 actions 版本与 go-version 钉法各只
# 能有一种（issue #138）。
#
# 为什么要有这条：actions 版本混用（checkout@v4/@v7、setup-go@v5/@v6/@v7、
# setup-node@v4/@v5）与 go-version 三种钉法（精确 patch / 次版本 / 文件）都
# 不红灯，但都是审计噪音：升级时容易漏掉个别作业；三个作业可能跑在不同 patch
# 版本上 ⇒ 排查「CI 红本地绿」多一个变量。靠人盘点 = 下次又混起来。
#
# 判据口径（每种 action 允许的主版本写在本文件里，是唯一真相源）：
#   - 每个 uses: <action>@<version> 的版本必须等于该 action 的允许版本；
#     用了允许清单外的 action ⇒ 红；
#   - setup-go 一律用 go-version-file（真相源 = 各模块自己的 go.mod）；
#     出现 go-version: 字面量 ⇒ 红；
#   - setup-node 的 node-version 必须 ≥ site/package.json 的 engines.node 下限。
#
# 失败形态是变红；判据跑不起来（读不到 workflow / 清单解析不到）同样判红。
set -uo pipefail

cd "$(dirname "$0")/.."

# 允许的主版本（每种 action 只允许一个）。
ALLOWED_VERSIONS="actions/checkout=7
actions/setup-go=7
actions/setup-node=7
actions/upload-pages-artifact=5
actions/deploy-pages=5
actions/configure-pages=6"

WF_DIR=.github/workflows
fail=0

note() {
  echo "✗ $*"
  fail=1
}

if [ ! -d "${WF_DIR}" ]; then
  echo "✗ 找不到 ${WF_DIR}——判据跑不起来不许报绿"
  exit 1
fi

WF_FILES=$(git -c core.quotePath=false ls-files "${WF_DIR}/*.yml" "${WF_DIR}/*.yaml" || true)
if [ -z "${WF_FILES}" ]; then
  echo "✗ ${WF_DIR} 下没有 workflow 文件——判据跑不起来不许报绿"
  exit 1
fi

# 查某个 action 的允许主版本；不在清单里则返回空。
allowed_version() {
  local action=$1 entry
  for entry in ${ALLOWED_VERSIONS}; do
    case "${entry}" in
      "${action}="*) printf '%s\n' "${entry#*=}"; return 0 ;;
    esac
  done
  return 1
}

# ── ① actions 版本：每个 action 全仓只允许一个主版本 ─────────────────────
echo "▸ 全仓 workflow 的 actions 版本盘点："
for wf in ${WF_FILES}; do
  while IFS= read -r line; do
    ref=$(printf '%s\n' "${line}" | sed -E 's/.*uses:[[:space:]]*([^[:space:]#]+).*/\1/')
    case "${ref}" in
      *@*) ;;
      *) continue ;;
    esac
    action="${ref%@*}"
    version="${ref##*@}"
    printf '  %-30s %s@%s\n' "${wf}" "${action}" "${version}"
    want=$(allowed_version "${action}" || true)
    if [ -z "${want}" ]; then
      note "${wf}：用了允许清单外的 action → ${action}@${version}"
      continue
    fi
    if [ "${version}" != "v${want}" ]; then
      note "${wf}：${action} 版本不统一 → @${version}（全仓统一 @v${want}）"
    fi
  done < <(grep -E 'uses:' "${wf}" || true)
done

# ── ② go 版本钉法：只允许 go-version-file ────────────────────────────────
for wf in ${WF_FILES}; do
  if grep -qE '^[[:space:]]*go-version:' "${wf}"; then
    note "${wf}：出现 go-version: 字面量——go 版本钉法必须统一为 go-version-file（各模块自己的 go.mod）"
  fi
done

# ── ③ node 版本不得低于 site/ 的 engines 下限 ───────────────────────────
ENGINE_MIN=$(node -p 'const fs=require("fs");const p=JSON.parse(fs.readFileSync("site/package.json","utf8"));const e=(p.engines&&p.engines.node)||"";const m=String(e).match(/(\d+)/);m?m[1]:""' 2>/dev/null || true)
if [ -z "${ENGINE_MIN}" ]; then
  note "site/package.json 的 engines.node 读不到——判据跑不起来不许报绿"
else
  echo "▸ site/ 的 engines.node 下限：${ENGINE_MIN}"
  for wf in ${WF_FILES}; do
    while IFS= read -r nv; do
      [ -n "${nv}" ] || continue
      if [ "${nv}" -lt "${ENGINE_MIN}" ]; then
        note "${wf}：node-version ${nv} 低于 site/ 的 engines.node 下限（>=${ENGINE_MIN}）"
      fi
    done < <(grep -oE 'node-version:[^0-9]*[0-9]+' "${wf}" | grep -oE '[0-9]+$' || true)
  done
fi

if [ "${fail}" -ne 0 ]; then
  echo "workflow 版本卫生门禁判红：actions 版本不统一 / go 版本钉法不统一 / node 版本低于 site/ 的 engines 下限"
  exit 1
fi
echo "✅ workflow 版本卫生门禁通过：actions 版本全仓各一种、go 版本统一走 go-version-file、node 版本满足 site/ 的 engines 下限"
