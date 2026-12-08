// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// keyMaterialArg names authentication material and keys: subscriber keys (K, OPc, OP),
// authentication subscription data, vectors and their parts (RAND, AUTN, XRES, AUTS, MAC-S, SQN)
// and derived keys (Kausf, Kseaf, Kamf, KgNB, NH, NAS keys). Identifiers are left to the
// redacting core; key material is never logged, not even at Debug.
// K and Key count only as a field (subscriber.Key), not as a bare variable: a map key named
// "key" is common and harmless.
var keyMaterialArg = regexp.MustCompile(`(?i)((^|\.)(opc|op|permanentkey|encpermanentkey|authsubs\w*|` +
	`authenticationsubscription\w*|sqn\w*|concsqn\w*|macs|maca|auts|autn|xres\w*|xresstar|resstar|rand|` +
	`kausf|kseaf|kamf|kgnb|knh|nh|knasenc|knasint|kn3iwf|ktngf|ktwif|ckprime|ikprime|ck|ik|ak)\.|\w\.(k|key)\.)`)

// skipVendorDir: vendored code is not the component's own.
const skipVendorDir = "vendor"

var keyLogCall = regexp.MustCompile(`^(Debug|Info|Warn|Error|Fatal|Panic)`)

// TestNoKeyMaterialInLogs parses every non-test Go file of the component: no log call may take
// an argument that names key material.
func TestNoKeyMaterialInLogs(t *testing.T) {
	root := ".."
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == skipVendorDir || d.Name() == ".git") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			return perr
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || !keyLogCall.MatchString(sel.Sel.Name) {
				return true
			}
			var recv string
			switch r := sel.X.(type) {
			case *ast.SelectorExpr:
				recv = r.Sel.Name
			case *ast.Ident:
				recv = r.Name
			}
			if !strings.HasSuffix(recv, "Log") && !strings.HasSuffix(recv, "Logger") {
				return true
			}
			for _, a := range call.Args {
				if _, lit := a.(*ast.BasicLit); lit {
					continue
				}
				if src := keyArgText(a); keyMaterialArg.MatchString("." + src) {
					t.Errorf("%s: log argument %q names key material", fset.Position(a.Pos()), strings.TrimSuffix(src, "."))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// keyArgText is the identifiers of an argument, dot-separated; len(x) and cap(x) are bounded
// and dropped.
func keyArgText(e ast.Expr) string {
	var b strings.Builder
	ast.Inspect(e, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			if id, ok := x.Fun.(*ast.Ident); ok && (id.Name == "len" || id.Name == "cap") {
				return false
			}
		case *ast.Ident:
			b.WriteString(x.Name + ".")
		}
		return true
	})
	return b.String()
}
