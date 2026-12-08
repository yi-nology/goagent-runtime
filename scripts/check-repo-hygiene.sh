#!/usr/bin/env bash
# 仓内卫生门禁：Makefile 的 .PHONY 必须覆盖全部目标；仓内 .go 文件必须带尾换行
# （issue #139）。
#
# 为什么要有这条：
#   - .PHONY 漏一个目标 ⇒ 目录/文件与目标同名时 make 会「以为目标是最新的」
#     而跳过执行——判据入口静默不跑是最坏的失败形态（看起来绿，其实没跑）；
#   - .go 文件缺尾换行 ⇒ gofmt 判不齐，且每次工具链 diff 都多一行噪声。
#
# 判据是机械的、且双向的：.PHONY 声明集 ⇄ Makefile 目标集（漏声明红、声明了不
# 存在的目标也红）；仓内 .go 文件逐个核尾字节。
# 失败形态是变红；判据跑不起来同样判红。
set -uo pipefail

cd "$(dirname "$0")/.."

fail=0

note() {
  echo "✗ $*"
  fail=1
}

# ── ① .PHONY 必须覆盖全部 Makefile 目标 ───────────────────────────────────
# 目标 = 行首「名字:」且名字不是点开头的（.PHONY 自身与其它特殊目标不算业务目标）。
targets=$(grep -E '^[A-Za-z0-9_][A-Za-z0-9_.-]*:' Makefile | sed -E 's/:.*$//' | sort -u | tr '\n' ' ' || true)
phony=$(sed -nE 's/^\.PHONY:[[:space:]]*//p' Makefile | tr ' ' '\n' | grep -v '^$' | sort -u | tr '\n' ' ' || true)

if [ -z "${targets}" ]; then
  note "Makefile 解析不到任何目标——判据跑不起来不许报绿"
fi
if [ -z "${phony}" ]; then
  note "Makefile 解析不到 .PHONY 声明——判据跑不起来不许报绿"
fi

for t in ${targets}; do
  case " ${phony} " in
    *" ${t} "*) ;;
    *) note "Makefile 目标未登记进 .PHONY → ${t}" ;;
  esac
done
for p in ${phony}; do
  case " ${targets} " in
    *" ${p} "*) ;;
    *) note ".PHONY 声明了不存在的目标 → ${p}" ;;
  esac
done

# ── ② 仓内 .go 文件必须带尾换行 ───────────────────────────────────────────
missing=""
while IFS= read -r f; do
  [ -n "${f}" ] || continue
  if [ -n "$(tail -c 1 "${f}")" ]; then
    missing="${missing} ${f}"
  fi
done < <(git -c core.quotePath=false ls-files '*.go')
if [ -n "${missing}" ]; then
  note "仓内 .go 文件缺文件尾换行 →${missing}"
fi

echo "ℹ️ Makefile 目标：${targets}"
echo "ℹ️ .PHONY 声明：${phony}"

if [ "${fail}" -ne 0 ]; then
  echo "仓内卫生门禁判红：.PHONY 未覆盖全部目标，或有 .go 文件缺文件尾换行"
  exit 1
fi
echo "✅ 仓内卫生门禁通过：.PHONY 覆盖全部 Makefile 目标（双向）；仓内 .go 文件均带尾换行"
