package cluster

// goroutine_gate_test.go —— 仓级 goroutine 门禁自证（issue #123）。
//
// 本仓纪律（AGENTS.md）：goroutine 一律走 oekit/concurrency/async.GoSafe，
// 不裸 go func。裸 goroutine 里的一次 panic 直接杀进程——「心跳失败不中断
// 执行」那类语义在裸 goroutine 下根本兑现不了（panic 杀进程 ≠ 失败不中断）。
//
// 为什么用 go/ast 而不是字符串匹配：只认**真正的 Go 语句**，不认注释里
// 出现的「go func」字样，也不认字符串字面量里的同形文本——门禁只该在
// 真违规时红。
//
// 扫描范围是**整仓**（含嵌套模块 bridge/ 与 artifactstore/s3/）：纪律是
// 仓级的，嵌套模块与本仓共用同一次 CI（ci.yml 的 bridge / artifact-s3
// 作业），门禁不留缺口。仓里没有「仓级包」，本用例放在 #123 修复的包里
// （裸 goroutine 最初在这里暴露），扫描范围不受所在包限制。

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoBareGoroutineInProductionCode 整仓生产代码不得出现裸 goroutine
// （任何 go 语句都算——裸 goroutine 即便只调一个具名函数也一样不受控）。
//
// 反向验证：把 cluster/machine.go 的 async.GoSafe 改回裸 go func，本用例转红。
func TestNoBareGoroutineInProductionCode(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			// 跳过版本库与依赖目录（不是本仓源码）。
			if name == ".git" || name == "node_modules" ||
				(strings.HasPrefix(name, ".") && name != "..") {
				return fs.SkipDir
			}
			return nil
		}
		// 只判生产代码：测试代码里的 goroutine 由用例自己收口。
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			ast.Inspect(decl, func(n ast.Node) bool {
				if gs, ok := n.(*ast.GoStmt); ok {
					t.Errorf("%s:%d 生产代码出现裸 goroutine——必须走 async.GoSafe（issue #123）",
						path, fset.Position(gs.Pos()).Line)
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("扫描整仓生产代码: %v", err)
	}
}
