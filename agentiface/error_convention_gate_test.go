package agentiface

// error_convention_gate_test.go —— 仓级错误构造门禁自证（issue #125）。
//
// 本仓纪律（AGENTS.md 工程约定第 1 条）：错误处理用
// github.com/oekit/pkg/errors（New/Newf/Wrap/Wrapf），**不混 stdlib errors**，
// 且不得用 fmt.Errorf 绕开 oekit errors 的构造出口——出口单点，code/字段面
// 与统计才挂得上；漏网处会静默降级为裸错误。
//
// 为什么用 go/ast 而不是字符串匹配：只认**真正的 import 与调用**，
// 不认注释里出现的「fmt.Errorf」字样，也不认字符串字面量里的同形文本——
// 门禁只该在真违规时红。
//
// 扫描范围是**整仓**（含嵌套模块 bridge/ 与 artifactstore/s3/）：纪律是仓级的，
// 嵌套模块与本仓共用同一次 CI（ci.yml 的 bridge / artifact-s3 作业），
// 门禁不留缺口。仓里没有「仓级包」，本用例放在 #125 修复的包里
// （stdlib errors 混用最初在 agentiface 暴露），扫描范围不受所在包限制。
//
// 白名单：examples/（样例代码，issue #125 明确「样例代码不计」）。

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoStdlibErrorsInProductionCode 整仓生产代码不得 import stdlib
// "errors"，也不得调 fmt.Errorf——两条都要归口 github.com/oekit/pkg/errors。
//
// 判据是**机械计数**：残留 stdlib errors 导入数 = 0 且 fmt.Errorf 调用数 = 0。
//
// 反向验证：把 agentiface/contract.go 的 import 改回 stdlib "errors"，
// 本用例转红并报出「残留 stdlib errors 导入数 = 1」。
func TestNoStdlibErrorsInProductionCode(t *testing.T) {
	fset := token.NewFileSet()
	var stdlibHits, fmtErrorfHits []string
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
		// 只判生产代码：测试代码里的判据用法（errors.Is/As）属常规做法。
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		// 样例代码白名单（issue #125：examples/ 下的少量 fmt.Errorf 不计）。
		if strings.Contains(filepath.ToSlash(path), "/examples/") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, imp := range file.Imports {
			if imp.Path != nil && imp.Path.Value == "\"errors\"" {
				stdlibHits = append(stdlibHits,
					path+":"+itoa(fset.Position(imp.Pos()).Line))
			}
		}
		for _, decl := range file.Decls {
			ast.Inspect(decl, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				x, ok := sel.X.(*ast.Ident)
				if !ok || x.Name != "fmt" || sel.Sel.Name != "Errorf" {
					return true
				}
				fmtErrorfHits = append(fmtErrorfHits,
					path+":"+itoa(fset.Position(sel.Pos()).Line))
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("扫描整仓生产代码: %v", err)
	}
	if len(stdlibHits) > 0 {
		t.Errorf("残留 stdlib errors 导入数 = %d（判据：必须 = 0）——%s；"+
			"错误构造出口必须单点（github.com/oekit/pkg/errors），issue #125",
			len(stdlibHits), strings.Join(stdlibHits, ", "))
	}
	if len(fmtErrorfHits) > 0 {
		t.Errorf("残留 fmt.Errorf 调用数 = %d（判据：必须 = 0）——%s；"+
			"不得绕开 oekit errors 的构造出口，issue #125",
			len(fmtErrorfHits), strings.Join(fmtErrorfHits, ", "))
	}
}

// itoa 极小的行号转字符串（门禁只需要十进制行号，不值得引 strconv）。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
