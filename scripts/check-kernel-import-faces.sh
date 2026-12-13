#!/usr/bin/env bash
# kernel 契约面门禁：pgstore/ 与 sqliteadapter/ 对 kernel 的 import 必须落在
# AGENTS.md 声明的两个封闭集合内（issue #137 / ADR-0020）。
#
# 为什么要有这条：AGENTS.md 的八包清单滞后于 kernel 的包面扩张——生产代码
# 已经 import scheduling（租约判定面）与 runner（选择判据本体），却没进清单。
# 字面违规、精神合规（消费的是 kernel 的判据本体，不是本仓另写一套），但
# 「清单靠人记得更新」正是下一次真越界的入口：纪律文本与现实必须机械对账。
#
# 判据是**双向**的：
#   - 实际 import 落在清单外 ⇒ 红（越界）；
#   - 清单里有、实际没人用 ⇒ 红（清单过时：否则下一个人会照着过时清单理解
#     边界，边界与现实就漂了）。
#
# 清单从 AGENTS.md 解析（纪律文本是真相源，脚本只对账、不另存一份）。
# 失败形态是变红；判据跑不起来（go list 失败 / 清单解析不到）同样判红。
#
# 清单解析口径（2026-12-14 修）：清单 = marker 之后**紧邻**的那串反引号包名；
# 其后的说明性注解**不是**清单成员。此前口径是「把整行的反引号全收进来」，
# 于是一条注解「（`backend` 已于 kernel#658 改指 guardx 上游，不再消费 kernel 侧）」
# 把已下线的 backend 又算成清单成员 ⇒ 清单过时判红（主干 CI 红，PR #241 引入）。
# 判据本体被改过 ⇒ 必须自证它仍有牙齿（--selftest，见下）。
set -uo pipefail

SELF_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "${SELF_DIR}/.."

# 纪律适用范围：AGENTS.md「对 kernel 的 import 只允许契约面」点名的两个参考实现。
SCOPED_PKGS="./pgstore ./sqliteadapter"
KERNEL_PREFIX="github.com/yi-nology/goagent-kernel/"
# 清单文件（自证可覆盖到临时清单；生产不设 ⇒ 恒为仓内 AGENTS.md）。
AGENTS_FILE="${AGENTS_FILE:-AGENTS.md}"

fail=0

note() {
  echo "✗ $*"
  fail=1
}

# ── 清单解析：从 AGENTS.md 取两个封闭集合 ────────────────────────────────
# 契约面行以「契约面（生产代码）：」开头；判据套件面行以
# 「判据套件面（测试代码额外允许）：」开头。集合成员 = marker 之后**紧邻**的
# 连续反引号包名串；其后若接说明性注解，注解里的包名不算成员。
parse_faces() {
  local marker=$1 line rest
  line=$(grep -F "${marker}" "${AGENTS_FILE}" | head -1 || true)
  [ -n "${line}" ] || return 1
  rest=${line#*"${marker}"}
  printf '%s\n' "${rest}" \
    | grep -oE '^ *(`[A-Za-z0-9_./-]+`)( +`[A-Za-z0-9_./-]+`)*' \
    | grep -oE '`[A-Za-z0-9_./-]+`' \
    | tr -d '`' | sort -u | tr '\n' ' '
}

# 集合差：a 中有、b 中没有的成员。
diff_set() {
  local a=$1 b=$2 x
  for x in ${a}; do
    case " ${b} " in
      *" ${x} "*) ;;
      *) printf '%s\n' "${x}" ;;
    esac
  done
}

# ── 自证（--selftest / 每次判定前自动跑）：证明本判据仍能判红 ─────────────
#
# 为什么必须有：判据本体刚被改过（清单解析口径）。没有自证的门禁 = 没人证明
# 过它能判红 ⇒ 它可能一直绿着而无人发现。纪律：**先自证、再收口** —— 自证放在
# 「主判定红 ⇒ exit 1」之前，否则最需要自证的时候（真红）自证根本执行不到。
#
# 做法：**驱动真实脚本**（子进程 + 注入清单文件与依赖面），不在本文件里重写一份
# 判定逻辑（重写 ⇒ 被测代码压根没被执行 ⇒ 自证自身失效）。
# 断言双判据（macOS bash 3.2 上「只看退出码」会假绿）：
#   ① 输出里不许有错误痕迹（✗ / 判红 / Traceback）；
#   ② 必须出现成功标记（正向断言比黑名单可靠）。
selftest_case() {
  local name="$1" want_rc="$2" want_str="$3" manifest="$4" prod="$5" test="$6"
  local dir out rc
  dir=$(mktemp -d "${TMPDIR:-/tmp}/kernel-faces-selftest.XXXXXX") || return 1
  printf '%s\n' "${manifest}" > "${dir}/AGENTS.md"
  out=$(AGENTS_FILE="${dir}/AGENTS.md" \
        KERNEL_FACES_PROD="${prod}" \
        KERNEL_FACES_TEST="${test}" \
        bash "${SELF_DIR}/check-kernel-import-faces.sh" --selftest-case 2>&1)
  rc=$?
  rm -rf "${dir}"
  if [ "${rc}" != "${want_rc}" ]; then
    echo "✗ 自证用例 ${name}：退出码 ${rc}，期望 ${want_rc}"
    printf '%s\n' "${out}" | sed 's/^/    /'
    return 1
  fi
  if ! printf '%s\n' "${out}" | grep -qF "${want_str}"; then
    echo "✗ 自证用例 ${name}：输出缺期望标记「${want_str}」"
    printf '%s\n' "${out}" | sed 's/^/    /'
    return 1
  fi
  if [ "${want_rc}" = "0" ] && printf '%s\n' "${out}" | grep -qE '✗|判红|Traceback'; then
    echo "✗ 自证用例 ${name}：期望通过但输出里有错误痕迹"
    printf '%s\n' "${out}" | sed 's/^/    /'
    return 1
  fi
  echo "✅ 自证用例 ${name} 通过（退出码 ${rc}，命中「${want_str}」）"
  return 0
}

selftest_run() {
  local rc=0
  # 用例 ①：注解里的包名不算清单成员（本次修复的判据本体）
  selftest_case "注解不计成员" 0 "✅ kernel 契约面门禁通过" \
'  - 契约面（生产代码）：`alpha` `beta`
  - 判据套件面（测试代码额外允许）：`gamma` `delta`（`zeta` 已于 upstream#1 改指 other 上游，不再消费 kernel 侧）' \
    "alpha beta" "alpha beta gamma delta" || rc=1
  # 用例 ②：清单里有、实际没人用 ⇒ 必须判红（清单过时）
  selftest_case "清单过时判红" 1 "清单过时" \
'  - 契约面（生产代码）：`alpha` `beta`
  - 判据套件面（测试代码额外允许）：`gamma` `zeta`' \
    "alpha beta" "alpha beta gamma" || rc=1
  # 用例 ③：实际 import 落在清单外 ⇒ 必须判红（越界）
  selftest_case "越界判红" 1 "越界" \
'  - 契约面（生产代码）：`alpha` `beta`
  - 判据套件面（测试代码额外允许）：`gamma` `delta`' \
    "alpha beta" "alpha beta gamma delta ghost" || rc=1
  return ${rc}
}

case "${1:-}" in
  --selftest)
    selftest_run
    exit $?
    ;;
  --selftest-case)
    : # 自证注入的子调用：跳过自证本身，直接跑主判定
    ;;
  *)
    # 先自证、再收口：自证不过 ⇒ 不许继续报绿（否则最需要自证时自证跑不到）。
    if ! selftest_run; then
      echo "kernel 契约面门禁：自证未过 ⇒ 不判绿（判据可能已失去牙齿）"
      exit 1
    fi
    ;;
esac

contract_faces=$(parse_faces '契约面（生产代码）：' || true)
suite_faces=$(parse_faces '判据套件面（测试代码额外允许）：' || true)

if [ -z "${contract_faces}" ]; then
  note "AGENTS.md 解析不到「契约面（生产代码）：」集合——清单格式变了？判据跑不起来不许报绿。"
fi
if [ -z "${suite_faces}" ]; then
  note "AGENTS.md 解析不到「判据套件面（测试代码额外允许）：」集合——清单格式变了？判据跑不起来不许报绿。"
fi

# ── 实际 import 面 ───────────────────────────────────────────────────────
# 生产面 = 包自身的 Imports；测试面 = 测试变体的 TestImports ∪ XTestImports。
# 「判据套件面」判的是**测试面减去生产面**的差集——那才是测试额外引入的包。
#
# 自证注入点：生产不设 KERNEL_FACES_PROD / KERNEL_FACES_TEST ⇒ 恒走真 go list。
prod_faces=""
test_faces=""
if [ -n "${KERNEL_FACES_PROD:-}${KERNEL_FACES_TEST:-}" ]; then
  prod_faces="${KERNEL_FACES_PROD:-}"
  test_faces="${KERNEL_FACES_TEST:-}"
  echo "ℹ️ 依赖面为**注入值**（自证模式）——非真实 import 面"
else
  for pkg in ${SCOPED_PKGS}; do
    if ! out=$(go list -f '{{range .Imports}}{{println .}}{{end}}' "${pkg}" 2>&1); then
      note "go list ${pkg} 失败——判据跑不起来不许报绿："
      printf '%s\n' "${out}" | head -5
      continue
    fi
    prod_faces="${prod_faces} $(printf '%s\n' "${out}" | grep -F "${KERNEL_PREFIX}" | sed "s|${KERNEL_PREFIX}||" | sort -u | tr '\n' ' ')"

    if ! out=$(go list -f '{{range .TestImports}}{{println .}}{{end}}{{range .XTestImports}}{{println .}}{{end}}' -test "${pkg}" 2>&1); then
      note "go list -test ${pkg} 失败——判据跑不起来不许报绿："
      printf '%s\n' "${out}" | head -5
      continue
    fi
    test_faces="${test_faces} $(printf '%s\n' "${out}" | grep -F "${KERNEL_PREFIX}" | sed "s|${KERNEL_PREFIX}||" | sort -u | tr '\n' ' ')"
  done
fi

prod_list=$(printf '%s\n' ${prod_faces} | sort -u | tr '\n' ' ')
test_list=$(printf '%s\n' ${test_faces} | sort -u | tr '\n' ' ')
extra_list=$(diff_set "${test_list}" "${prod_list}" | tr '\n' ' ')

echo "ℹ️ 实际生产面（${SCOPED_PKGS}）：${prod_list}"
echo "ℹ️ 实际测试面额外：${extra_list}"
echo "ℹ️ 清单契约面：${contract_faces}"
echo "ℹ️ 清单判据套件面：${suite_faces}"

# ── ① 生产面必须落在契约面内 ─────────────────────────────────────────────
out_of_contract=$(diff_set "${prod_list}" "${contract_faces}")
if [ -n "${out_of_contract}" ]; then
  note "生产代码 import 了契约面之外的 kernel 包（AGENTS.md 越界）→ ${out_of_contract}"
fi

# ── ② 契约面里的包必须真的被用（清单不得过时）────────────────────────────
unused_contract=$(diff_set "${contract_faces}" "${prod_list}")
if [ -n "${unused_contract}" ]; then
  note "契约面清单里有、实际没人用的 kernel 包（清单过时）→ ${unused_contract}"
fi

# ── ③ 测试额外面必须落在判据套件面内 ─────────────────────────────────────
out_of_suite=$(diff_set "${extra_list}" "${suite_faces}")
if [ -n "${out_of_suite}" ]; then
  note "测试代码 import 了判据套件面之外的 kernel 包（AGENTS.md 越界）→ ${out_of_suite}"
fi

# ── ④ 判据套件面里的包必须真的被用 ───────────────────────────────────────
unused_suite=$(diff_set "${suite_faces}" "${extra_list}")
if [ -n "${unused_suite}" ]; then
  note "判据套件面清单里有、实际没人用的 kernel 包（清单过时）→ ${unused_suite}"
fi

if [ "${fail}" -ne 0 ]; then
  echo "kernel 契约面门禁判红：清单与实际 import 面不一致（越界或清单过时）"
  exit 1
fi
echo "✅ kernel 契约面门禁通过：${SCOPED_PKGS} 的生产面落在 AGENTS.md 契约面内、测试额外面落在判据套件面内，且清单无过时条目"
