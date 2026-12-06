package seamline_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
)

const modulePrefix = "github.com/muyuzhong/seamline/"

func TestGoModDirectiveAndStdlibOnly(t *testing.T) {
	raw, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	hasGo123 := false
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "//") {
			continue
		}
		switch fields[0] {
		case "go":
			if len(fields) != 2 || fields[1] != "1.23" {
				t.Fatalf("go.mod must pin exact 'go 1.23' directive, got %q", line)
			}
			hasGo123 = true
		case "require", "replace", "toolchain":
			t.Fatalf("go.mod must stay zero-dependency without %q: %q", fields[0], line)
		}
	}
	if !hasGo123 {
		t.Fatalf("go.mod missing 'go 1.23' directive")
	}

	fset := token.NewFileSet()
	err = filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == ".artideck" || d.Name() == "bin") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, perr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if perr != nil {
			return perr
		}
		for _, imp := range file.Imports {
			p, uerr := strconv.Unquote(imp.Path.Value)
			if uerr != nil {
				return uerr
			}
			first, _, _ := strings.Cut(p, "/")
			if strings.Contains(first, ".") && !strings.HasPrefix(p, modulePrefix) {
				t.Errorf("%s imports non-stdlib dependency %q", path, p)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk Go sources: %v", err)
	}
}

func TestBrokerLockHierarchyStatic(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "internal/broker/broker.go", nil, 0)
	if err != nil {
		t.Fatalf("parse broker.go: %v", err)
	}

	foundActor := false
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok || ts.Name.Name != "sessionActor" {
				continue
			}
			foundActor = true
			st, ok := ts.Type.(*ast.StructType)
			if !ok {
				t.Fatalf("sessionActor must be a struct")
			}
			for _, f := range st.Fields.List {
				if isBrokerType(f.Type) {
					t.Errorf("sessionActor must not hold a Broker reference (prevents actor.mu -> b.mu lock inversion)")
				}
			}
		}
	}
	if !foundActor {
		t.Fatalf("sessionActor struct not found in internal/broker/broker.go")
	}

	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Body == nil || !isBrokerType(fn.Recv.List[0].Type) {
			continue
		}
		recv := fn.Recv.List[0].Names[0].Name
		checkNoBlockingWhileBrokerLocked(t, fset, fn.Name.Name, recv, fn.Body.List)
	}
}

func isBrokerType(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == "Broker"
}

func checkNoBlockingWhileBrokerLocked(t *testing.T, fset *token.FileSet, fnName, recv string, stmts []ast.Stmt) {
	t.Helper()
	held := false
	for _, stmt := range stmts {
		if call := exprCall(stmt); call != nil {
			if isMutexMethod(call, recv, "Lock", "RLock") {
				held = true
				continue
			}
			if isMutexMethod(call, recv, "Unlock", "RUnlock") {
				held = false
				continue
			}
		}
		if !held {
			continue
		}
		ast.Inspect(stmt, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if sel.Sel.Name == "Lock" || sel.Sel.Name == "RLock" {
				if !isMutexMethod(call, recv, "Lock", "RLock") {
					t.Errorf("%s (%s): blocking %s while holding %s.mu", fnName, fset.Position(call.Pos()), sel.Sel.Name, recv)
				}
			}
			if inner, ok := sel.X.(*ast.SelectorExpr); ok {
				if id, ok := inner.X.(*ast.Ident); ok && id.Name == recv && inner.Sel.Name == "store" {
					t.Errorf("%s (%s): storage call %s.store.%s while holding %s.mu", fnName, fset.Position(call.Pos()), recv, sel.Sel.Name, recv)
				}
			}
			return true
		})
	}
}

func exprCall(stmt ast.Stmt) *ast.CallExpr {
	es, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return nil
	}
	call, _ := es.X.(*ast.CallExpr)
	return call
}

func isMutexMethod(call *ast.CallExpr, recv string, methods ...string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	matched := false
	for _, m := range methods {
		if sel.Sel.Name == m {
			matched = true
			break
		}
	}
	if !matched {
		return false
	}
	muSel, ok := sel.X.(*ast.SelectorExpr)
	if !ok || muSel.Sel.Name != "mu" {
		return false
	}
	id, ok := muSel.X.(*ast.Ident)
	return ok && id.Name == recv
}

func TestServerNeverEmitsCollidingEventError(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "internal/server/server.go", nil, 0)
	if err != nil {
		t.Fatalf("parse server.go: %v", err)
	}
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		if s, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(s, "event: error") {
			t.Errorf("%s: SSE control frame must use event: stream_error, never event: error", fset.Position(lit.Pos()))
		}
		return true
	})
}

func TestDefaultConfigInvariants(t *testing.T) {
	if broker.DefaultIdleSessionTTL < broker.DefaultIdempotencyWindow {
		t.Fatalf("DefaultIdleSessionTTL (%v) must be >= DefaultIdempotencyWindow (%v)", broker.DefaultIdleSessionTTL, broker.DefaultIdempotencyWindow)
	}
	if broker.DefaultLeaseTTL > broker.DefaultActiveRunIdleTimeout {
		t.Fatalf("DefaultLeaseTTL (%v) must be <= DefaultActiveRunIdleTimeout (%v)", broker.DefaultLeaseTTL, broker.DefaultActiveRunIdleTimeout)
	}
	if hotwindow.DefaultMaxActiveRunBytes < int64(broker.DefaultMaxEventBytes) {
		t.Fatalf("DefaultMaxActiveRunBytes (%d) must be >= DefaultMaxEventBytes (%d)", hotwindow.DefaultMaxActiveRunBytes, broker.DefaultMaxEventBytes)
	}
}

var mdLinkRe = regexp.MustCompile(`!?\[[^\]]*\]\(([^)]+)\)`)

func TestMarkdownRelativeLinksExist(t *testing.T) {
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == ".artideck" || d.Name() == "bin") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".md") {
			return nil
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		dir := filepath.Dir(path)
		for _, m := range mdLinkRe.FindAllStringSubmatch(string(raw), -1) {
			target := strings.TrimSpace(m[1])
			if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") ||
				strings.HasPrefix(target, "mailto:") || strings.HasPrefix(target, "#") {
				continue
			}
			filePart, _, _ := strings.Cut(target, "#")
			if filePart == "" {
				continue
			}
			resolved := filepath.Join(dir, filePart)
			if _, statErr := os.Stat(resolved); statErr != nil {
				t.Errorf("%s: broken relative link %q (resolved %q)", path, target, resolved)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk markdown files: %v", err)
	}
}
