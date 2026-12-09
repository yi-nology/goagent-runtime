#!/usr/bin/env bash
# 外部 Harness 真二进制验收矩阵门禁（runtime#174）。
#
# 为什么要有这条：#174 把「纸面矩阵」推进为「可机械校验的验收矩阵」。矩阵的
# 价值全在「每格都有证据」——格子一旦腐烂（用例被删/改名、证据等级被抹掉），
# 矩阵读起来仍完全正常，没人会逐条 grep ⇒ 它就从「判据」退化成「承诺」。
#
# 判据（全部机械）：
#   - 六维度 × 四执行体的表必须存在；表头列序与维度行齐全，缺一即红；
#   - 每格非空，且只能是两种形态之一：
#       ① 有用例指针（pkg.TestFunc）**且**标了证据等级
#          （真二进制 / 真进程 / 协议面 / 接缝面）——「有指针但没说是哪一级证据」
#          等于没交代，等同纸面支持；
#       ② 显式 Unsupported（原因：…）——必须写原因，不写理由的阻塞等于没交代；
#   - 文档里出现的每个用例指针都必须指向**真实存在**的测试函数（少一条即红）。
#
# 失败形态是变红；判据跑不起来（文档缺失 / 表解析不出）同样判红——不许报绿。
#
# 自证判红：bash scripts/check-harness-matrix.sh --selftest
#   在临时目录里造「好样例 / 坏样例」，断言好样例绿、五个坏样例各红；
#   临时文件全落在 mktemp 目录里，跑完即删（仓内零残留）。
set -uo pipefail

cd "$(dirname "$0")/.."

# 矩阵文档。GAK_HARNESS_MATRIX_DOC 只给自证/临时文档用，默认永远是仓内那份。
DOC="${GAK_HARNESS_MATRIX_DOC:-docs/EXTERNAL-HARNESS.md}"
START_MARK="<!-- harness-matrix:start -->"
END_MARK="<!-- harness-matrix:end -->"

# 矩阵表头列序与维度行清单（机械对账用，勿手改脚本——改矩阵请改文档）。
# 分隔符用 |：列名本身含空格（"通用 CLI" / "Claude Code"），不能用空格切。
REQ_COLS="维度|通用 CLI|Codex|Claude Code|OpenCode"
REQ_ROWS="执行|流式|续跑|取消|沙箱|对账"
# 证据等级词表：指针必须标出等级，否则「有指针」与「纸面支持」无法区分。
REQ_LEVELS="真二进制|真进程|凭证真机|协议面|接缝面"

fail=0
pointers=""

note() {
  echo "✗ $*"
  fail=1
}

# check_matrix 判一次矩阵文档；DOC 由调用方决定（自证时指向临时副本）。
check_matrix() {
  fail=0

  # ── ① 矩阵文档必须在 ──────────────────────────────────────────────────
  if [ ! -f "${DOC}" ]; then
    note "验收矩阵文档不存在 → ${DOC}"
    echo "外部 Harness 矩阵门禁判红：矩阵文档缺失（判据跑不起来不许报绿）"
    return 1
  fi

  # ── ② 抽矩阵表区段 ────────────────────────────────────────────────────
  table=$(awk -v s="${START_MARK}" -v e="${END_MARK}" '
    index($0, s) { inside = 1; next }
    index($0, e) { inside = 0; next }
    inside { print }
  ' "${DOC}")

  if [ -z "${table}" ]; then
    note "矩阵表解析不出来（标记缺失或表为空）→ ${DOC}"
    return 1
  fi

  # ── ③ 逐格判「有指针（带证据等级）或显式 Unsupported（带原因）」 ──────────
  problems=$(printf '%s\n' "${table}" | awk -v req_cols="${REQ_COLS}" -v req_rows="${REQ_ROWS}" -v levels="${REQ_LEVELS}" '
    BEGIN {
      nc = split(req_cols, cols, "|")
      nr = split(req_rows, rows, "|")
      nl = split(levels, lv, "|")
      problems = 0
    }
    function trim(s) {
      gsub(/^[ \t]+/, "", s); gsub(/[ \t]+$/, "", s); return s
    }
    function has_ptr(s) { return (s ~ /[a-z][a-z0-9_\/-]*\.Test[A-Za-z0-9_]+/) }
    function has_unsupported(s) { return (index(s, "Unsupported") > 0) }
    function has_reason(s) { return (index(s, "原因：") > 0) }
    function has_level(s, i) {
      for (i = 1; i <= nl; i++) if (index(s, lv[i]) > 0) return 1
      return 0
    }
    {
      line = $0
      if (line !~ /^\|/) next
      n = split(line, cell, "|")
      cnt = 0
      for (i = 2; i < n; i++) { cnt++; c[cnt] = trim(cell[i]) }
      if (cnt < 2) next
      if (c[1] ~ /^-+$/) next
      if (!header_seen) {
        header_seen = 1
        ncols = cnt
        if (cnt != nc) {
          print "矩阵表头列数不对（期望 " nc " 列，得到 " cnt " 列）"
          problems++
        }
        for (i = 1; i <= cnt && i <= nc; i++) {
          if (c[i] != cols[i]) {
            print "矩阵表头第 " i " 列应为「" cols[i] "」，得到「" c[i] "」"
            problems++
          }
        }
        next
      }
      if (cnt != ncols) {
        print "矩阵行列数与表头不一致（期望 " ncols " 列）→ " c[1]
        problems++
      }
      rowidx = 0
      for (i = 1; i <= nr; i++) if (c[1] == rows[i]) { rowidx = i; break }
      if (rowidx == 0) {
        print "矩阵行不是六个维度之一 → " c[1]
        problems++
        next
      }
      if (rowidx in seen) {
        print "矩阵维度重复 → " c[1]
        problems++
      }
      seen[rowidx] = 1
      for (i = 2; i <= cnt; i++) {
        if (c[i] == "") {
          print "矩阵有空格子（无证据也无标注 ⇒ 判红）→ " c[1] " / 第 " i " 列"
          problems++
          continue
        }
        if (has_unsupported(c[i])) {
          if (!has_reason(c[i])) {
            print "Unsupported 格没写原因 → " c[1] " / 第 " i " 列"
            problems++
          }
          continue
        }
        if (!has_ptr(c[i])) {
          print "矩阵格既没有用例指针也没有显式 Unsupported → " c[1] " / 第 " i " 列"
          problems++
          continue
        }
        if (!has_level(c[i])) {
          print "矩阵格有指针但没标证据等级（真二进制/真进程/协议面/接缝面）→ " c[1] " / 第 " i " 列"
          problems++
        }
      }
    }
    END {
      if (!header_seen) { print "矩阵表头解析不出来"; problems++ }
      for (i = 1; i <= nr; i++) if (!(i in seen)) {
        print "矩阵缺维度行 → " rows[i]
        problems++
      }
      if (problems > 0) exit 1
    }
  ')
  if [ $? -ne 0 ]; then
    printf '%s\n' "${problems}" | sed 's/^/✗ /'
    fail=1
  fi

  # ── ④ 每个指针指向的测试函数必须真实存在 ──────────────────────────────
  pointers=$(grep -oE '[a-z][a-z0-9_/-]*\.Test[A-Za-z0-9_]+' "${DOC}" | sort -u || true)
  if [ -z "${pointers}" ]; then
    note "矩阵文档里一个用例指针都没有"
  fi
  while IFS= read -r ptr; do
    [ -n "${ptr}" ] || continue
    pkg="${ptr%%.*}"
    fn="${ptr##*.}"
    if [ -d "${pkg}" ]; then
      # 常规写法：包段 = 仓内相对目录。
      if ! grep -rq --include='*.go' "func ${fn}(" "${pkg}/"; then
        note "指针指向的测试函数不存在 → ${ptr}"
      fi
      continue
    fi
    # 兜底写法：包段 = 目录基名（如 container ⇒ externalharness/container）。
    # 为什么要兜底：带斜杠的指针（externalharness/container.TestX）在正文里
    # 会被文档指路门禁当成「仓库内路径」⇒ 必须存在 ⇒ 判红；基名写法没这问题。
    hits=""
    while IFS= read -r h; do
      [ -n "${h}" ] || continue
      if [ "$(basename "$(dirname "${h}")")" = "${pkg}" ]; then
        hits="${hits} ${h}"
      fi
    done <<< "$(grep -rl --include='*_test.go' "func ${fn}(" . 2>/dev/null | sed 's#^\./##' | sort -u)"
    if [ -z "${hits}" ]; then
      note "指针指向的测试函数不存在（或不在 ${pkg} 包里）→ ${ptr}"
    fi
  done <<< "${pointers}"

  # ── ⑤ 真二进制用例未安装即 skip ⇒ 文档必须写起法 ───────────────────────
  if ! grep -q '起法' "${DOC}"; then
    note "文档没写真机验收起法（真二进制用例未安装即 skip ⇒ 起法必须写在文档里）"
  fi

  return $fail
}

# mutate 造一个坏样例：$1=源文档 $2=目标文档 $3=变异模式。
# 每个模式都只破坏**一条**判据，用来证明那条判据真的会红。
mutate() {
  local src="$1" dst="$2" mode="$3"
  case "${mode}" in
    empty)
      awk -F'|' 'BEGIN{OFS="|"} /^(\| 执行 \|)/ { $3 = "" } { print }' "${src}" > "${dst}" ;;
    fake-pointer)
      sed 's#TestTwoExternalExecutorsSameTask#TestPointerDoesNotExist#' "${src}" > "${dst}" ;;
    no-reason)
      sed 's#Unsupported（原因：#Unsupported（#' "${src}" > "${dst}" ;;
    no-level)
      sed 's#（真二进制：真子进程 sh + python3 跑同一结构化任务，结果三轴 full/known）#（真子进程 sh + python3）#' "${src}" > "${dst}" ;;
    missing-row)
      grep -v '^| 流式 |' "${src}" > "${dst}" ;;
    *)
      echo "✗ 未知变异模式 → ${mode}"
      return 1 ;;
  esac
  # 变异必须真的改动了内容：否则「坏样例」其实还是好样例，判据就没被证伪。
  if cmp -s "${src}" "${dst}"; then
    echo "✗ 变异「${mode}」没改动任何内容（坏样例构造失败）"
    return 1
  fi
  return 0
}

# 临时目录放全局：EXIT trap 在函数返回后才跑，局部变量那时已出作用域
# （set -u 下会炸成 "unbound variable"，临时目录就删不掉了）。
SELFTEST_TMP=""

run_selftest() {
  local out rc bad=0 saved_doc
  saved_doc="${DOC}"
  SELFTEST_TMP=$(mktemp -d 2>/dev/null) || { echo "✗ mktemp 失败：判据跑不起来不许报绿"; return 1; }
  trap 'rm -rf "${SELFTEST_TMP:-}"' EXIT
  tmp="${SELFTEST_TMP}"

  cp "${saved_doc}" "${tmp}/good.md" || { echo "✗ 读不到基准文档 ${saved_doc}"; return 1; }

  echo "ℹ️ 自证判红：好样例必须绿，坏样例必须红（临时文件在 ${SELFTEST_TMP}，跑完即删）"

  DOC="${tmp}/good.md"
  if out=$(check_matrix 2>&1); then rc=0; else rc=1; fi
  if [ $rc -eq 0 ]; then
    echo "  ✅ 好样例判绿（判据自身可用）"
  else
    echo "  ❌ 好样例判红——判据自身有问题："
    printf '%s\n' "${out}" | sed 's/^/      /'
    bad=1
  fi

  for mode in empty fake-pointer no-reason no-level missing-row; do
    if ! mutate "${tmp}/good.md" "${tmp}/bad-${mode}.md" "${mode}"; then
      bad=1
      continue
    fi
    DOC="${tmp}/bad-${mode}.md"
    if out=$(check_matrix 2>&1); then rc=0; else rc=1; fi
    if [ $rc -ne 0 ]; then
      echo "  ✅ 坏样例「${mode}」判红"
    else
      echo "  ❌ 坏样例「${mode}」被判绿——判据漏判"
      bad=1
    fi
  done

  DOC="${saved_doc}"
  if [ $bad -ne 0 ]; then
    echo "外部 Harness 矩阵门禁自测判红：坏样例没被判红（判据漏判）"
    return 1
  fi
  echo "✅ 外部 Harness 矩阵门禁自测通过：好样例绿、5 个坏样例各红"
  return 0
}

if [ "${1:-}" = "--selftest" ]; then
  run_selftest
  exit $?
fi

if check_matrix; then
  echo "ℹ️ 矩阵指针（逐条核存在性）："
  printf '%s\n' "${pointers}" | sed 's/^/  /'
  echo "✅ 外部 Harness 矩阵门禁通过：六维度 × 四执行体每格有指针（带证据等级）或显式 Unsupported（带原因），指针指向的用例全部存在"
  exit 0
fi
echo "外部 Harness 矩阵门禁判红：矩阵有空格子 / 缺维度行 / 缺证据等级 / Unsupported 缺原因 / 指针指向的用例不存在"
exit 1
