#!/usr/bin/env bash
# 共享语义对照门禁（issue #176）：矩阵登记段逐条核对。
#
# 为什么要有这条：共享语义对照矩阵（docs/SHARED-SEMANTICS.md）把「两侧行为
# 一致」写成了一句声明 + 若干 file:line。声明会腐烂——文件挪了、行号漂了、
# 用例改名了、PG 形态的用例挪到 CI 跑不到的包里，文档照样读起来完全正常，
# 直到有人拿它当契约用。判据必须机械：
#
#   ① 登记的 file:line 必须真实存在（文件在、行号在范围内、该行非空）；
#   ② 登记的用例名必须在仓内真的存在（某个 _test.go 里有同名测试函数）；
#   ③ 判「一致」的项必须有对账用例（没有 ⇒ 不许自称共享）；
#   ④ 判「分立」的项必须写明裁决要点（边界不写 ⇒ 不许降级）；
#   ⑤ PG 形态的项，其运行包必须真被 CI 的 integration 作业跑到
#      （本地跑过 ≠ CI 跑得到）；
#   ⑥ 一致项的数量不得少于 issue #4 的下限（≥ 5）。
#
# 失败形态是变红；判据跑不起来（文档缺失/登记段缺失/ci.yml 缺失）同样判红
# ——不许报绿。
set -uo pipefail

cd "$(dirname "$0")/.."

# go 命令一律 GOWORK=off：仓外若还套一层 go.work，workspace 模式会把本仓的
# 模块图换成 workspace 的 ⇒ 判的就不再是本仓。
export GOWORK=off

DOC=docs/SHARED-SEMANTICS.md
CI_FILE=.github/workflows/ci.yml
FENCE='```shared-semantics'
MIN_CONSISTENT=5

fail=0

note() {
  echo "✗ $*"
  fail=1
}

if [ ! -f "${DOC}" ]; then
  echo "✗ 共享语义对照表不存在 → ${DOC}"
  exit 1
fi

# ── 抽出机器登记段（围栏内的行）─────────────────────────────────────────
rows=$(awk -v fence="${FENCE}" '
  index($0, fence) == 1 { inblock = 1; next }
  inblock && /^```/ { inblock = 0; next }
  inblock { print }
' "${DOC}")

if [ -z "${rows}" ]; then
  echo "✗ ${DOC} 里没有 ${FENCE} 机器登记段——判据跑不起来不许报绿"
  exit 1
fi

# ── CI integration 作业真跑的包（PG 形态必须落在其中）────────────────────
integration_pkgs=""
if [ ! -f "${CI_FILE}" ]; then
  note "找不到 ${CI_FILE}——判据跑不起来不许报绿"
else
  start=$(grep -n '^  integration:' "${CI_FILE}" | head -1 | cut -d: -f1)
  if [ -z "${start}" ]; then
    note "${CI_FILE} 里没有 integration 作业——PG 形态的用例无处落地"
  else
    end=$(awk -v s="${start}" 'NR>s && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { print NR; exit }' "${CI_FILE}")
    [ -n "${end}" ] || end=$(wc -l < "${CI_FILE}" | tr -d ' ')
    integration_pkgs=$(sed -n "${start},${end}p" "${CI_FILE}" \
      | grep -oE 'go test \./[A-Za-z0-9_./-]+' \
      | sed -E 's|^go test \./||' | sed -E 's|/$||' | sort -u | tr '\n' ' ')
  fi
fi

# ── 核一条 file:line 证据 ────────────────────────────────────────────────
check_evidence() {
  local ref=$1 id=$2 side=$3
  local file line total content
  file="${ref%%:*}"
  line="${ref##*:}"
  if [ "${file}" = "${ref}" ] || [ -z "${line}" ]; then
    note "${id}：${side} 证据格式不对（要 file:line）→ ${ref}"
    return
  fi
  if [ ! -f "${file}" ]; then
    note "${id}：${side} 证据的文件不存在 → ${file}"
    return
  fi
  case "${line}" in
    ''|*[!0-9]*)
      note "${id}：${side} 证据的行号不是数字 → ${ref}"
      return
      ;;
  esac
  total=$(wc -l < "${file}" | tr -d ' ')
  if [ "${line}" -lt 1 ] || [ "${line}" -gt "${total}" ]; then
    note "${id}：${side} 证据的行号越界（该文件共 ${total} 行）→ ${ref}"
    return
  fi
  content=$(sed -n "${line}p" "${file}")
  if [ -z "$(printf '%s' "${content}" | tr -d '[:space:]')" ]; then
    note "${id}：${side} 证据指向空行 → ${ref}"
  fi
}

# ── 核一个用例名（仓内某个测试文件里必须有同名测试函数）──────────────────
check_test_name() {
  local name=$1 id=$2
  local f found=0
  while IFS= read -r f; do
    if grep -q "^func ${name}(" "${f}"; then
      found=1
      break
    fi
  done < <(git -c core.quotePath=false ls-files --cached --others --exclude-standard '*_test.go')
  if [ "${found}" -ne 1 ]; then
    note "${id}：登记的用例名在仓内找不到 → ${name}"
  fi
}

# ── 逐条核对登记行 ──────────────────────────────────────────────────────
consistent=0
diverged=0
total_rows=0

while IFS='|' read -r id verdict wf_ev c_ev tests pkg forms summary; do
  [ -n "${id}" ] || continue
  total_rows=$((total_rows + 1))
  case "${id}" in
    *[!A-Za-z0-9]*)
      note "登记行编号只能是字母数字 → ${id}"
      ;;
  esac
  case "${verdict}" in
    一致) consistent=$((consistent + 1)) ;;
    分立) diverged=$((diverged + 1)) ;;
    *)
      note "${id}：判定字段只能是 一致 或 分立 → ${verdict}"
      ;;
  esac

  # 登记编号必须在对照表正文里出现（表与登记段不许漂移）。
  if ! grep -q "| ${id} |" "${DOC}"; then
    note "${id}：对照表正文里没有这一行（表与登记段漂移）"
  fi

  # workflow 侧证据
  if [ -z "${wf_ev}" ] || [ "${wf_ev}" = "-" ]; then
    note "${id}：workflow 侧证据不能为空"
  else
    for ref in ${wf_ev//,/ }; do
      check_evidence "${ref}" "${id}" "workflow"
    done
  fi

  # cluster 侧证据
  if [ -z "${c_ev}" ] || [ "${c_ev}" = "-" ]; then
    note "${id}：cluster 侧证据不能为空（分立项也要指到最近的代码面）"
  else
    for ref in ${c_ev//,/ }; do
      check_evidence "${ref}" "${id}" "cluster"
    done
  fi

  # 一致性断言用例名
  if [ -z "${tests}" ] || [ "${tests}" = "-" ]; then
    if [ "${verdict}" = "一致" ]; then
      note "${id}：判「一致」却没有对账用例——不允许「声明共享、行为分叉」"
    fi
  else
    for name in ${tests//,/ }; do
      check_test_name "${name}" "${id}"
    done
  fi

  # 运行包
  if [ -z "${pkg}" ]; then
    note "${id}：运行包不能为空"
  else
    dir=$(printf '%s' "${pkg}" | sed -E 's|^\./||; s|/$||')
    if [ -z "${dir}" ] || [ ! -d "${dir}" ]; then
      note "${id}：运行包目录不存在 → ${pkg}"
    elif printf '%s' "${forms}" | grep -q 'PG'; then
      case " ${integration_pkgs} " in
        *" ${dir} "*) ;;
        *)
          note "${id}：PG 形态的运行包没被 CI integration 作业跑到 → ${pkg}"
          ;;
      esac
    fi
  fi

  # 裁决要点（分立项必须写明边界）
  if [ -z "${summary}" ]; then
    note "${id}：裁决要点不能为空（分立项必须写明边界）"
  fi
done <<< "${rows}"

if [ "${total_rows}" -eq 0 ]; then
  note "机器登记段里一行都没有——判据跑不起来不许报绿"
fi

if [ "${consistent}" -lt "${MIN_CONSISTENT}" ]; then
  note "判「一致」的项只有 ${consistent} 条，少于 issue #4 的下限 ${MIN_CONSISTENT}"
fi

echo "ℹ️ 登记段统计：共 ${total_rows} 项（一致 ${consistent} / 分立 ${diverged}）"
echo "ℹ️ CI integration 作业真跑的包：${integration_pkgs:-（无）}"

if [ "${fail}" -ne 0 ]; then
  echo "共享语义对照门禁判红：登记的 file:line / 用例名 / 运行包与实际不一致"
  exit 1
fi
echo "✅ 共享语义对照门禁通过：登记段 ${total_rows} 项（一致 ${consistent} / 分立 ${diverged}）逐条可核；file:line 真实存在、用例名真实存在、PG 形态真被 CI integration 跑到"
