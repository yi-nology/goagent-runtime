#!/usr/bin/env bash
# 升级矩阵门禁：矩阵每格都要有真实用例指针，指针指向的测试函数必须真实存在
# （issue #177）。
#
# 为什么要有这条：矩阵的价值全在「每格都有真实用例指针」。指针一旦腐烂
# （用例被删、被改名），矩阵读起来仍完全正常——没人会逐条 grep——于是它
# 从「判据」退化成「承诺」。判据必须机械：
#   - 每个操作格要么有指针、要么显式写「未支持」（不许留空）；
#   - 每个指针指向的测试函数必须真实存在（少一条即红）；
#   - 兼容纪律清单必须写全三类面（快照格式 / 事件形状 / 存储表结构），且每
#     类面都要写明「哪些变更会显式拒绝」与「哪些会静默错」。
#
# 失败形态是变红；判据跑不起来（文档缺失 / 矩阵表解析不出）同样判红——
# 不许报绿。
set -uo pipefail

cd "$(dirname "$0")/.."

DOC="docs/UPGRADE-MATRIX.md"
START_MARK="<!-- upgrade-matrix:start -->"
END_MARK="<!-- upgrade-matrix:end -->"

fail=0

note() {
  echo "✗ $*"
  fail=1
}

# ── ① 矩阵文档必须在 ──────────────────────────────────────────────────────
if [ ! -f "${DOC}" ]; then
  note "升级矩阵文档不存在 → ${DOC}"
  echo "升级矩阵门禁判红：矩阵文档缺失（判据跑不起来不许报绿）"
  exit 1
fi

# ── ② 矩阵表：逐格判「有指针或显式未支持」+ 场景编号唯一 ──────────────────
table=$(awk -v s="${START_MARK}" -v e="${END_MARK}" '
  index($0, s) { inside = 1; next }
  index($0, e) { inside = 0 }
  inside { print }
' "${DOC}")

if [ -z "${table}" ]; then
  note "矩阵表解析不出来（标记缺失或表为空）→ ${DOC}"
else
  problems=$(printf '%s\n' "${table}" | awk '
    BEGIN { nreq = split("Run Resume ReturnTo Approve 事件消费", req, " ") }
    function trim(s) {
      gsub(/^[ \t]+/, "", s); gsub(/[ \t]+$/, "", s); return s
    }
    function has_pointer(s) { return (s ~ /[a-z][a-z0-9_\/-]*\.Test[A-Za-z0-9_]+/) }
    function has_unsupported(s) { return (index(s, "未支持") > 0) }
    {
      line = $0
      if (line !~ /^\|/) next
      if (line ~ /^\|[[:space:]:|-]*\|?[[:space:]]*$/) next
      n = split(line, cell, "|")
      count = 0
      for (i = 2; i < n; i++) { count++; c[count] = trim(cell[i]) }
      if (!header_seen) {
        header_seen = 1
        ncols = count
        for (i = 1; i <= count; i++) { colseen[c[i]] = 1 }
        next
      }
      if (count != ncols) {
        print "矩阵行的列数与表头不一致（期望 " ncols " 列）→ " line
        problems++
      }
      if (c[1] == "") {
        print "矩阵行没有场景名 → " line
        problems++
      } else if (match(c[1], /UM-[0-9]+/) == 0) {
        print "矩阵场景行没有编号 → " c[1]
        problems++
      } else {
        sid = substr(c[1], RSTART, RLENGTH)
        if (sid in seen) {
          print "矩阵场景编号重复 → " sid
          problems++
        }
        seen[sid] = 1
      }
      for (i = 2; i <= count; i++) {
        if (c[i] == "") {
          print "矩阵有空格子（无指针也无标注 ⇒ 判红）→ " c[1]
          problems++
          continue
        }
        if (!has_pointer(c[i]) && !has_unsupported(c[i])) {
          print "矩阵格既没有用例指针也没有「未支持」标注 → " c[1] " / 第 " i " 列"
          problems++
        }
      }
    }
    END {
      if (!header_seen) { print "矩阵表头解析不出来"; problems++ }
      for (i = 1; i <= nreq; i++) {
        if (!(req[i] in colseen)) {
          print "矩阵表头缺少操作列 → " req[i]
          problems++
        }
      }
      if (problems > 0) exit 1
    }
  ')
  if [ $? -ne 0 ]; then
    printf '%s\n' "${problems}" | sed 's/^/✗ /'
    fail=1
  fi
fi

# ── ③ 每个指针指向的测试函数必须真实存在 ──────────────────────────────────
pointers=$(grep -oE '[a-z][a-z0-9_/-]*\.Test[A-Za-z0-9_]+' "${DOC}" | sort -u || true)
if [ -z "${pointers}" ]; then
  note "矩阵文档里一个用例指针都没有"
fi
while IFS= read -r ptr; do
  [ -n "${ptr}" ] || continue
  pkg="${ptr%%.*}"
  fn="${ptr##*.}"
  if [ ! -d "${pkg}" ]; then
    note "指针指向的包不存在 → ${ptr}"
    continue
  fi
  if ! grep -rq --include='*.go' "func ${fn}(" "${pkg}/"; then
    note "指针指向的测试函数不存在 → ${ptr}"
  fi
done <<< "${pointers}"

# ── ④ 兼容纪律清单：三类面齐全，且每类面都写明拒绝与静默错 ────────────────
check_face() {
  local face="$1"
  local body
  body=$(awk -v face="${face}" '
    /^#/ {
      if (inface) { exit }
      inface = (index($0, face) > 0)
      next
    }
    inface { print }
  ' "${DOC}")
  if [ -z "${body}" ]; then
    note "兼容纪律清单缺少「${face}」面 → ${DOC}"
    return
  fi
  if ! printf '%s\n' "${body}" | grep -q "显式拒绝"; then
    note "兼容纪律清单的「${face}」面没写明哪些变更会显式拒绝"
  fi
  if ! printf '%s\n' "${body}" | grep -q "静默错"; then
    note "兼容纪律清单的「${face}」面没写明哪些变更会静默错（必须禁止）"
  fi
}

check_face "快照格式"
check_face "事件形状"
check_face "存储表结构"

echo "ℹ️ 矩阵指针（逐条核存在性）："
printf '%s\n' "${pointers}" | sed 's/^/  /'

if [ "${fail}" -ne 0 ]; then
  echo "升级矩阵门禁判红：矩阵有空格子 / 缺操作列 / 指针指向的用例不存在 / 纪律清单缺面"
  exit 1
fi
echo "✅ 升级矩阵门禁通过：矩阵每格有指针或显式「未支持」，指针指向的测试函数全部存在，三类兼容面齐全"
