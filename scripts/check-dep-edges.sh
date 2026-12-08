#!/usr/bin/env bash
# 依赖面门禁：纯判据包不得链数据库驱动（runtime issue #10 的机器判据）。
#
# 为什么要有这条：`storage` 曾把「判据面（Provider 契约 + 内存实现）」与
# 「绑定胶水（OpenSQLite → sqliteadapter）」打包在同一个包里。Go 的依赖是
# **包级**的 ⇒ 只要 import 了 storage，modernc 驱动就进链接面 ⇒ 宿主自己
# 带一个同名注册 "sqlite" 的驱动时，同二进制 init 即 panic：
# `panic: sql: Register called twice for driver sqlite`。
#
# 判据口径：纯判据包的**生产依赖面与测试依赖面**都不得出现数据库驱动。
# 失败形态是**变红**；判据跑不起来（go list 失败）同样判红——不许报绿。
#
# 第二条判据（issue #125）：**错误构造面**——整仓生产代码不得 import stdlib
# errors、不得调 fmt.Errorf；错误构造出口必须单点（github.com/oekit/pkg/errors）。
# 判据是机械计数：残留 stdlib errors 导入数 = 0 且 fmt.Errorf 调用数 = 0。
# 白名单：examples/（样例代码，issue #125 明确不计）。
set -uo pipefail

cd "$(dirname "$0")/.."

# 声明面：纯判据包（只有契约与判据实现，零驱动边）。
PURE_PKGS=${PURE_PKGS:-"./storage ./artifactstore ./artifactstore/localfs ./artifactstore/artifactstoretest"}

# 被禁的驱动：它们在 init 里往进程级全局表注册驱动名，
# 同名第二次注册直接 panic（宿主侧事故的机制面）。
FORBIDDEN_DRIVERS=(
  "modernc.org/sqlite"
  "github.com/mattn/go-sqlite3"
  "github.com/glebarez/go-sqlite"
  "github.com/jackc/pgx"
)

fail=0

check_pkg() {
  local pkg=$1 mode=$2 label=$3
  local deps
  if ! deps=$(go list -deps $mode "$pkg" 2>&1); then
    echo "✗ go list -deps $mode $pkg 失败——判据跑不起来不许报绿："
    printf '%s\n' "$deps" | head -5
    fail=1
    return
  fi
  for drv in "${FORBIDDEN_DRIVERS[@]}"; do
    if printf '%s\n' "$deps" | grep -q "^${drv}"; then
      echo "✗ $pkg（$label 依赖面）链入驱动 $drv —— 纯判据包不得带驱动边（issue #10）"
      fail=1
    fi
  done
}

for pkg in $PURE_PKGS; do
  check_pkg "$pkg" "" "生产"
  check_pkg "$pkg" "-test" "测试"
done

# 对象存储 SDK 边只允许在嵌套模块（artifactstore/s3）——主 module 的
# 「零对象存储 SDK」声明面靠这里机器判定，不靠 review 记得。
OBJ_SDKS="github.com/aws/aws-sdk-go-v2 github.com/minio/minio-go cloud.google.com/go/storage"
if ! root_deps=$(go list -deps ./... 2>&1); then
  echo "✗ go list -deps ./... 失败——对象 SDK 判据跑不起来不许报绿："
  printf '%s\n' "$root_deps" | head -5
  fail=1
else
  for sdk in $OBJ_SDKS; do
    if printf '%s\n' "$root_deps" | grep -q "^${sdk}"; then
      echo "✗ 主 module 链入对象存储 SDK $sdk —— SDK 边只许在 artifactstore/s3 嵌套模块"
      fail=1
    fi
  done
fi

# 错误构造面门禁（issue #125）：整仓生产代码不得 import stdlib errors、
# 不得调 fmt.Errorf——出口单点才有 code/字段面与统计挂得上。
# 扫描面：生产 .go 文件（非 _test.go），白名单 examples/。
# 注：变量一律用 ${} 定界——bash 3.2 会把多字节字符吃进变量名。
prod_go_list=$(find . -type d \( -name '.git' -o -name 'node_modules' \) -prune -o \
  -type f -name '*.go' -not -name '*_test.go' -not -path './examples/*' -print | sort)

stdlib_errors_n=0
stdlib_errors_files=""
for f in $prod_go_list; do
  # 只认「独立成行的 "errors"」——即 import 行，不是注释里的同形文本。
  if grep -q '^[[:space:]]*"errors"$' "$f"; then
    stdlib_errors_n=$((stdlib_errors_n + 1))
    stdlib_errors_files="${stdlib_errors_files} $f"
  fi
done

fmt_errorf_n=0
fmt_errorf_files=""
for f in $prod_go_list; do
  # 行首注释里的「fmt.Errorf」字样不算调用（只判真实调用行）。
  n=$(grep -n 'fmt\.Errorf(' "$f" 2>/dev/null | grep -v ':[[:space:]]*//' | wc -l | tr -d ' ')
  if [ "$n" -gt 0 ]; then
    fmt_errorf_n=$((fmt_errorf_n + n))
    fmt_errorf_files="${fmt_errorf_files} $f"
  fi
done

if [ "${stdlib_errors_n}" -ne 0 ]; then
  echo "✗ 残留 stdlib errors 导入数 = ${stdlib_errors_n}（判据：必须 = 0）——${stdlib_errors_files}"
  echo "  错误构造出口必须单点：改用 github.com/oekit/pkg/errors（issue #125）"
  fail=1
fi
if [ "${fmt_errorf_n}" -ne 0 ]; then
  echo "✗ 残留 fmt.Errorf 调用数 = ${fmt_errorf_n}（判据：必须 = 0）——${fmt_errorf_files}"
  echo "  不得绕开 oekit errors 的构造出口（issue #125）"
  fail=1
fi
echo "ℹ️ 错误构造面门禁计数：残留 stdlib errors 导入数 = ${stdlib_errors_n}，残留 fmt.Errorf 调用数 = ${fmt_errorf_n}"

if [ "${fail}" -ne 0 ]; then
  echo "依赖面门禁判红：纯判据包带了驱动边，或主 module 链入了对象存储 SDK，或错误构造面未归口"
  exit 1
fi
echo "✅ 依赖面门禁通过：${PURE_PKGS} 的生产与测试依赖面均无数据库驱动；主 module 无对象存储 SDK；错误构造面已归口 oekit errors（stdlib errors 导入 0 处 / fmt.Errorf 0 处）"
