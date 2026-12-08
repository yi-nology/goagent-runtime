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
set -uo pipefail

cd "$(dirname "$0")/.."

# 纪律适用范围：AGENTS.md「对 kernel 的 import 只允许契约面」点名的两个参考实现。
SCOPED_PKGS="./pgstore ./sqliteadapter"
KERNEL_PREFIX="github.com/yi-nology/goagent-kernel/"
AGENTS_FILE=AGENTS.md

# 纪律判的是**本仓的模块图** ⇒ 屏蔽仓外那层 go.work（多仓共置的开发目录）。
# 本仓 go.mod 无 replace 指令 ⇒ 屏蔽 workspace 不影响依赖解析。
export GOWORK=off

fail=0

note() {
  echo "✗ $*"
  fail=1
}

# ── 清单解析：从 AGENTS.md 取两个封闭集合 ────────────────────────────────
# 契约面行以「契约面（生产代码）：」开头；判据套件面行以
# 「判据套件面（测试代码额外允许）：」开头。集合成员是反引号包裹的包名。
parse_faces() {
  local marker=$1 line
  line=$(grep -F "${marker}" "${AGENTS_FILE}" | head -1 || true)
  [ -n "${line}" ] || return 1
  printf '%s\n' "${line}" | grep -oE '`[A-Za-z0-9_./-]+`' | tr -d '`' | sort -u | tr '\n' ' '
}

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
prod_faces=""
test_faces=""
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
