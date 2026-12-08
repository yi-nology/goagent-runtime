#!/usr/bin/env bash
# 文档指路门禁：文档/注释里指向的仓库内入口必须真实存在（issue #136）。
#
# 为什么要有这条：PG 契约的本地复跑路径曾经四步全撞墙——README 与 skip
# 信息指着的 make integration / examples/docker-compose.yml / examples/pgstore
# / cmd/pgsmoke / CI 的 integration-pg 作业，全都不存在于本仓（那是 kernel
# 时代的指路，迁仓后没跟上）。
#
# 这类腐烂最贵的地方在于「读起来完全正常」：没人会去 ls 一遍指路提到的路径
# 是否存在，直到真要复跑的那天。所以判据必须机械：凡是文档里指向仓库内的
# 路径，逐条核存在性；凡是文档里提到的 make 目标与 go 包路径，逐条核可达；
# 凡是本单点名的幽灵入口，逐条禁写。
#
# 失败形态是变红；判据跑不起来（缺工具/读不到文件）同样判红——不许报绿。
set -uo pipefail

cd "$(dirname "$0")/.."

# 扫描面：仓内 markdown（排除 CHANGELOG——它是生成物且记录历史路径；排除
# site/src——站点有专属链接门禁 site/scripts/check-links.mjs）+ 仓内 .go
# 文件（skip 信息里的指路同样是指路）。
# core.quotePath=false：仓内有中文文件名，默认转义会把路径打瞎。
MD_FILES=$(git -c core.quotePath=false ls-files '*.md' | grep -v '^CHANGELOG\.md$' | grep -v '^site/src/' || true)
GO_FILES=$(git -c core.quotePath=false ls-files '*.go' | grep -v '^site/' || true)

# 免判清单：明确指向仓外（或纯假设名）的路径，行尾 # 之后写理由。
EXEMPT_FILE=scripts/doc-path-exempt.txt

fail=0

note() {
  echo "✗ $*"
  fail=1
}

# 免判判定：清单里逐字匹配（路径 + 理由）。
is_exempt() {
  local t=$1 line path
  [ -f "${EXEMPT_FILE}" ] || return 1
  while IFS= read -r line; do
    case "${line}" in
      ''|'#'*) continue ;;
    esac
    path=$(printf '%s' "${line%%#*}" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')
    [ -n "${path}" ] || continue
    [ "${path}" = "${t}" ] && return 0
  done < "${EXEMPT_FILE}"
  return 1
}

# ── ① 相对 markdown 链接必须可达 ─────────────────────────────────────────
# 解析每个 md 里 ](target) 形式的相对链接：相对**所在文件**的目录解析，
# 去掉 #锚点；指向目录要求目录存在，指向文件要求文件存在。
check_md_links() {
  local f target resolved dir
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    dir=$(dirname "${f}")
    while IFS= read -r target; do
      [ -n "${target}" ] || continue
      case "${target}" in
        http://*|https://*|mailto:*|'#'*|'/'*) continue ;;
      esac
      resolved="${target%%#*}"
      [ -n "${resolved}" ] || continue
      case "${resolved}" in
        */) [ -d "${dir}/${resolved}" ] || note "${f}：链接目标目录不存在 → ${target}" ;;
        *)  [ -e "${dir}/${resolved}" ] || note "${f}：链接目标不存在 → ${target}" ;;
      esac
    done < <(grep -oE '\]\([^)]+\)' "${f}" | sed -E 's/^\]\((.*)\)$/\1/' || true)
  done <<<"${MD_FILES}"
}

# ── ② 反引号里的仓库内路径必须存在 ───────────────────────────────────────
# 判据面：反引号包裹、像路径（至少一个 /）、**首段命中仓库根真实条目**
# （即「看起来像在指仓库里的某个位置」）的 token ⇒ 该路径必须真实存在。
#
# 三类不判：
#   - 绝对路径与站点路径（以 / 开头，如 /goagent-runtime/、/guide/x.html）；
#   - 概念性 token（没有 /，或首段不是仓库根条目，如 chat/openai 这种举例）；
#   - 明确指向仓外的条目（登记在 scripts/doc-path-exempt.txt，附理由）。
check_inline_paths() {
  local f token first roots
  roots=$(ls -1A | tr '\n' ' ')
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    while IFS= read -r token; do
      [ -n "${token}" ] || continue
      case "${token}" in
        /*) continue ;;
        */*) ;;
        *) continue ;;
      esac
      first="${token%%/*}"
      [ -n "${first}" ] || continue
      case " ${roots} " in
        *" ${first} "*) ;;
        *) continue ;;
      esac
      if is_exempt "${token}"; then continue; fi
      case "${token}" in
        */) [ -d "${token}" ] || note "${f}：反引号路径不存在 → ${token}" ;;
        *)  [ -e "${token}" ] || note "${f}：反引号路径不存在 → ${token}" ;;
      esac
    done < <(grep -oE '`[A-Za-z0-9_./-]+/[A-Za-z0-9_./-]*`' "${f}" | tr -d '`' | sort -u || true)
  done <<<"${MD_FILES}"
}

# ── ③ 文档提到的 make 目标必须在 Makefile 里 ──────────────────────────────
# 只扫 markdown：.go 注释里有指向本仓历史目标（make architecture-check）的
# 陈述，属 containerbackend 包域（另一包域的判据文本，本单不越界）。
check_make_targets() {
  local f target names
  names=$(grep -E '^[A-Za-z0-9_.-]+:' Makefile | sed -E 's/:.*$//' | sort -u | tr '\n' ' ')
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    while IFS= read -r target; do
      [ -n "${target}" ] || continue
      case " ${names} " in
        *" ${target} "*) ;;
        *) note "${f}：提到的 make 目标不存在 → make ${target}" ;;
      esac
    done < <(grep -oE 'make [A-Za-z0-9_.-]+' "${f}" | sed -E 's/^make //' | sort -u || true)
  done <<<"${MD_FILES}"
}

# ── ④ 文档里 go 命令行提到的包路径必须存在 ───────────────────────────────
# 只取 go test / go run / go build / go vet 命令行里的 ./xxx 参数——那是
# 「照着敲就能跑」的入口；别的 ./xxx 出现处（链接、路径片段）不判。
check_go_paths() {
  local f p
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    while IFS= read -r p; do
      [ -n "${p}" ] || continue
      p="${p%/...}"
      p="${p%/}"
      [ -n "${p}" ] || continue
      case "${p}" in
        .|..|...) continue ;;
      esac
      [ -d "${p}" ] || note "${f}：go 包路径不存在 → ${p}"
    done < <(grep -oE 'go (test|run|build|vet)[^`]*' "${f}" | grep -oE '\./[A-Za-z0-9_./-]+' | sed -E 's|^\./||' | sort -u || true)
  done <<<"${MD_FILES}"
}

# ── ⑤ 幽灵入口禁写（issue #136 点名的几个不存在的入口）─────────────────────
# 这几个路径在本仓不存在（kernel 时代遗留的指路）。它们一旦重新出现在
# 文档/注释里，就是「指路又指空了」——判红。
check_ghosts() {
  local f hit
  local ghosts='examples/docker-compose\.yml|cmd/pgsmoke|examples/pgstore|integration-pg'
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    hit=$(grep -nE "${ghosts}" "${f}" || true)
    if [ -n "${hit}" ]; then
      note "${f}：出现本仓不存在的幽灵入口（issue #136）→"
      printf '%s\n' "${hit}" | sed 's/^/    /'
    fi
  done <<<"${MD_FILES}"
  while IFS= read -r f; do
    [ -n "${f}" ] || continue
    hit=$(grep -nE "${ghosts}" "${f}" || true)
    if [ -n "${hit}" ]; then
      note "${f}：出现本仓不存在的幽灵入口（issue #136）→"
      printf '%s\n' "${hit}" | sed 's/^/    /'
    fi
  done <<<"${GO_FILES}"
}

# ── ⑥ 免判条目不得过期 ─────────────────────────────────────────────────
# 免判只为「明确指向仓外」而存在；某条免判路径若后来在本仓出现了，免判就
# 失效了（它已经是仓内路径，判据必须重新管它）⇒ 判红。
check_exemptions() {
  local line path
  [ -f "${EXEMPT_FILE}" ] || return 0
  while IFS= read -r line; do
    case "${line}" in
      ''|'#'*) continue ;;
    esac
    path=$(printf '%s' "${line%%#*}" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')
    [ -n "${path}" ] || continue
    if [ -e "${path}" ]; then
      note "免判条目过期（该路径在本仓已存在 ⇒ 免判不再成立）→ ${path}（见 ${EXEMPT_FILE}）"
    fi
  done < "${EXEMPT_FILE}"
}

check_md_links
check_inline_paths
check_make_targets
check_go_paths
check_ghosts
check_exemptions

if [ "${fail}" -ne 0 ]; then
  echo "文档指路门禁判红：文档/注释里有指向不存在的入口、缺失的 make 目标或不存在的包路径"
  exit 1
fi
echo "✅ 文档指路门禁通过：markdown 链接、反引号路径、make 目标、go 包路径全部可达；无幽灵入口"
