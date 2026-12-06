package seamline_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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

	walkGoFiles(t, func(path string, file *ast.File) {
		for _, imp := range file.Imports {
			p, uerr := strconv.Unquote(imp.Path.Value)
			if uerr != nil {
				t.Fatalf("unquote import in %s: %v", path, uerr)
			}
			first, _, _ := strings.Cut(p, "/")
			if strings.Contains(first, ".") && !strings.HasPrefix(p, modulePrefix) {
				t.Errorf("%s imports non-stdlib dependency %q", path, p)
			}
		}
	})
}

func TestPackageLayerDependencies(t *testing.T) {
	// Strict directed acyclic layer graph for production code:
	// model -> hotwindow -> broker -> server; simworker depends only on model.
	allowed := map[string][]string{
		"internal/model":     nil,
		"internal/hotwindow": {"internal/model"},
		"internal/broker":    {"internal/model", "internal/hotwindow"},
		"internal/server":    {"internal/model", "internal/broker"},
		"cmd/simworker":      {"internal/model"},
		"cmd/seamline":       {"internal/hotwindow", "internal/broker", "internal/server"},
	}

	walkGoFiles(t, func(path string, file *ast.File) {
		if strings.HasSuffix(path, "_test.go") {
			return
		}
		dir := filepath.ToSlash(filepath.Dir(path))
		allow, tracked := allowed[dir]
		if !tracked {
			return
		}
		for _, imp := range file.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", path, err)
			}
			if !strings.HasPrefix(p, modulePrefix) {
				continue
			}
			rel := strings.TrimPrefix(p, modulePrefix)
			if !slices.Contains(allow, rel) {
				t.Errorf("%s violates layer boundary: %s must not import %s (allowed: %v)", path, dir, rel, allow)
			}
		}
	})
}

func walkGoFiles(t *testing.T, fn func(path string, file *ast.File)) {
	t.Helper()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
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
		fn(path, file)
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

	brokerMutexFields := map[string]bool{}
	foundActor := false
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok {
				continue
			}
			switch ts.Name.Name {
			case "sessionActor":
				foundActor = true
				for _, f := range st.Fields.List {
					if isTypeName(f.Type, "Broker") {
						t.Errorf("sessionActor must not hold a Broker reference (prevents actor.mu -> b.mu lock inversion)")
					}
				}
			case "Broker":
				for _, f := range st.Fields.List {
					if containsMutexType(f.Type) {
						for _, name := range f.Names {
							brokerMutexFields[name.Name] = true
							if name.Name != "mu" {
								t.Errorf("Broker must not add global or striped mutex field %q (use per-session actors/entries so unrelated sessions never serialize)", name.Name)
							}
						}
					}
				}
			}
		}
	}
	if !foundActor {
		t.Fatalf("sessionActor struct not found in internal/broker/broker.go")
	}
	if !brokerMutexFields["mu"] {
		t.Fatalf("Broker.mu field not found in internal/broker/broker.go")
	}

	// Collect all top-level functions so we can also check helpers invoked under frameCache.mu.
	funcs := map[string]*ast.FuncDecl{}
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
			if fn.Recv == nil {
				funcs[fn.Name.Name] = fn
			}
		}
	}

	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		// 1. No Broker-level mutex (b.mu or any global/striped mutex field on Broker) may be held
		// across storage I/O or blocking acquisition of another mutex (e.g., actor.mu.Lock()).
		if fn.Recv != nil && isTypeName(fn.Recv.List[0].Type, "Broker") {
			recv := fn.Recv.List[0].Names[0].Name
			checkNoBlockingWhileBrokerLocked(t, fset, fn.Name.Name, recv, brokerMutexFields, fn.Body.List)
		}
		// 2. frameCache.mu (fc.mu) is a leaf relative to Broker.mu and sessionActor.mu:
		// neither fillFrameCache nor helpers called while fc.mu is held may lock a.mu or b.mu.
		if fn.Name.Name == "fillFrameCache" {
			checkFrameCacheLeafLock(t, fset, fn, funcs, map[string]bool{})
		}
	}
}

func isTypeName(expr ast.Expr, name string) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == name
}

func containsMutexType(expr ast.Expr) bool {
	found := false
	ast.Inspect(expr, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); ok && id.Name == "sync" && (sel.Sel.Name == "Mutex" || sel.Sel.Name == "RWMutex") {
			found = true
			return false
		}
		return true
	})
	return found
}

func checkNoBlockingWhileBrokerLocked(t *testing.T, fset *token.FileSet, fnName, recv string, mutexFields map[string]bool, stmts []ast.Stmt) {
	t.Helper()
	held := map[string]bool{}
	for _, stmt := range stmts {
		if field, action := brokerMutexOp(stmt, recv, mutexFields); field != "" {
			if action == "lock" {
				held[field] = true
			} else {
				delete(held, field)
			}
			continue
		}
		if len(held) == 0 {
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
				if f, _ := brokerMutexCall(call, recv, mutexFields); f == "" {
					t.Errorf("%s (%s): blocking %s while holding Broker lock(s) %v", fnName, fset.Position(call.Pos()), sel.Sel.Name, heldKeys(held))
				}
			}
			if inner, ok := sel.X.(*ast.SelectorExpr); ok {
				if id, ok := inner.X.(*ast.Ident); ok && id.Name == recv && inner.Sel.Name == "store" {
					t.Errorf("%s (%s): storage call %s.store.%s while holding Broker lock(s) %v", fnName, fset.Position(call.Pos()), recv, sel.Sel.Name, heldKeys(held))
				}
			}
			return true
		})
	}
}

func heldKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func brokerMutexOp(stmt ast.Stmt, recv string, mutexFields map[string]bool) (string, string) {
	es, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return "", ""
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok {
		return "", ""
	}
	return brokerMutexCall(call, recv, mutexFields)
}

func brokerMutexCall(call *ast.CallExpr, recv string, mutexFields map[string]bool) (string, string) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	var action string
	switch sel.Sel.Name {
	case "Lock", "RLock":
		action = "lock"
	case "Unlock", "RUnlock":
		action = "unlock"
	default:
		return "", ""
	}
	// Handle both b.mu.Lock() and striped b.opLocks[idx].Lock()
	target := sel.X
	if idx, ok := target.(*ast.IndexExpr); ok {
		target = idx.X
	}
	fieldSel, ok := target.(*ast.SelectorExpr)
	if !ok || !mutexFields[fieldSel.Sel.Name] {
		return "", ""
	}
	id, ok := fieldSel.X.(*ast.Ident)
	if !ok || id.Name != recv {
		return "", ""
	}
	return fieldSel.Sel.Name, action
}

func checkFrameCacheLeafLock(t *testing.T, fset *token.FileSet, fn *ast.FuncDecl, funcs map[string]*ast.FuncDecl, visited map[string]bool) {
	t.Helper()
	if visited[fn.Name.Name] {
		return
	}
	visited[fn.Name.Name] = true
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if id, ok := call.Fun.(*ast.Ident); ok {
			if callee, exists := funcs[id.Name]; exists {
				checkFrameCacheLeafLock(t, fset, callee, funcs, visited)
			}
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || (sel.Sel.Name != "Lock" && sel.Sel.Name != "RLock") {
			return true
		}
		muSel, ok := sel.X.(*ast.SelectorExpr)
		if !ok || muSel.Sel.Name != "mu" {
			return true
		}
		if id, ok := muSel.X.(*ast.Ident); ok && id.Name != "fc" && id.Name != "c" {
			t.Errorf("%s (%s): acquiring %s.mu.%s while frameCache.mu may be held risks lock-order inversion", fn.Name.Name, fset.Position(call.Pos()), id.Name, sel.Sel.Name)
		}
		return true
	})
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
