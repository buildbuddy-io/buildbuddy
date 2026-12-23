// Package asyncassert checks for fatal Testify assertions outside the test
// goroutine. It complements vet's testinggoroutine check for testing methods.
// It follows explicit go statements and Testify polling callbacks through
// package-local helpers, not arbitrary asynchronous APIs or dynamic dispatch.
// Only check package-level assertions with an explicit testing argument;
// an assertion object's receiver may hold an EventuallyWithT collector.
package asyncassert

import (
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
	"golang.org/x/tools/go/types/typeutil"
)

const (
	assertPkg  = "github.com/stretchr/testify/assert"
	requirePkg = "github.com/stretchr/testify/require"
)

var Analyzer = &analysis.Analyzer{
	Name:     "asyncassert",
	Doc:      "report fatal Testify assertions in goroutines and polling callbacks",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

func run(pass *analysis.Pass) (any, error) {
	if !slices.ContainsFunc(pass.Pkg.Imports(), func(p *types.Package) bool {
		return p.Path() == requirePkg || p.Path() == assertPkg
	}) {
		return nil, nil
	}

	// Collect asynchronous entry points and statically known callees in this
	// package. Index all files first: a helper may be declared after its use.
	info := pass.TypesInfo
	in := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	bodies := make(map[types.Object]*ast.BlockStmt)

	// Follow local closures only while their bindings cannot change.
	bind := func(id *ast.Ident, expr ast.Expr) {
		obj := info.Defs[id]
		if obj == nil || obj.Parent() == pass.Pkg.Scope() {
			return
		}
		if lit, ok := ast.Unparen(expr).(*ast.FuncLit); ok {
			bodies[obj] = lit.Body
		}
	}
	invalidate := func(expr ast.Expr) {
		if id, ok := ast.Unparen(expr).(*ast.Ident); ok {
			delete(bodies, info.Uses[id])
		}
	}
	type asyncCall struct {
		call   *ast.CallExpr
		origin token.Pos
	}
	var pending []asyncCall
	for n := range in.PreorderSeq(
		(*ast.FuncDecl)(nil), (*ast.AssignStmt)(nil), (*ast.ValueSpec)(nil), (*ast.RangeStmt)(nil),
		(*ast.UnaryExpr)(nil), (*ast.GoStmt)(nil), (*ast.CallExpr)(nil),
	) {
		switch n := n.(type) {
		case *ast.FuncDecl:
			if fn := info.Defs[n.Name]; fn != nil {
				bodies[fn] = n.Body
			}
		case *ast.AssignStmt:
			for _, lhs := range n.Lhs {
				invalidate(lhs)
			}
			if n.Tok == token.DEFINE && len(n.Lhs) == len(n.Rhs) {
				for i, lhs := range n.Lhs {
					bind(lhs.(*ast.Ident), n.Rhs[i])
				}
			}
		case *ast.ValueSpec:
			if len(n.Names) == len(n.Values) {
				for i, id := range n.Names {
					bind(id, n.Values[i])
				}
			}
		case *ast.RangeStmt:
			invalidate(n.Key)
			invalidate(n.Value)
		case *ast.UnaryExpr:
			if n.Op == token.AND {
				invalidate(n.X)
			}
		case *ast.GoStmt:
			// The arguments are evaluated before starting the goroutine.
			pending = append(pending, asyncCall{n.Call, n.Pos()})
		case *ast.CallExpr:
			if pred := pollingCallback(info, n); pred != nil {
				pending = append(pending, asyncCall{&ast.CallExpr{Fun: pred}, n.Pos()})
			}
		}
	}

	// Visit each reachable call once, including calls through local functions
	// and methods. Creating a closure (e.g. t.Run) does not execute its body.
	seen := make(map[*ast.CallExpr]bool)
	for len(pending) > 0 {
		call, origin := pending[0].call, pending[0].origin
		pending = pending[1:]
		if seen[call] {
			continue
		}
		seen[call] = true
		callee := typeutil.Callee(info, call)
		if fn, ok := callee.(*types.Func); ok && fatalAssertion(info, fn, call) {
			pos := pass.Fset.Position(origin)
			pass.ReportRangef(call.Fun, "%s.%s may call FailNow outside the test goroutine (started at %s:%d); return the error to the test or use the EventuallyWithT collector",
				fn.Pkg().Name(), fn.Name(), filepath.Base(pos.Filename), pos.Line)
		}

		body := bodies[callee]
		if lit, ok := ast.Unparen(call.Fun).(*ast.FuncLit); ok {
			body = lit.Body
		}
		if body == nil {
			continue
		}
		delete(bodies, callee)
		ast.Inspect(body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.CallExpr:
				pending = append(pending, asyncCall{n, origin})
			}
			return true
		})
	}
	return nil, nil
}

// Testify invokes the predicate in a new goroutine, even for EventuallyWithT.
func pollingCallback(info *types.Info, call *ast.CallExpr) ast.Expr {
	fn := typeutil.StaticCallee(info, call)
	if fn == nil || fn.Pkg() == nil || (fn.Pkg().Path() != requirePkg && fn.Pkg().Path() != assertPkg) {
		return nil
	}
	switch fn.Name() {
	case "Eventually", "Eventuallyf", "EventuallyWithT", "EventuallyWithTf", "Never", "Neverf":
		// Package functions take a testing object first. Bound methods
		// omit it; method expressions take the receiver instead.
		arg := 1
		if sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok {
			if selection := info.Selections[sel]; selection != nil && selection.Kind() == types.MethodVal {
				arg = 0
			}
		}
		if arg < len(call.Args) {
			return call.Args[arg]
		}
	}
	return nil
}

func fatalAssertion(info *types.Info, fn *types.Func, call *ast.CallExpr) bool {
	if fn.Pkg() == nil || fn.Signature().Recv() != nil || len(call.Args) == 0 {
		return false
	}
	switch fn.Pkg().Path() {
	case requirePkg:
		if fn.Name() == "New" {
			return false
		}
	case assertPkg:
		if fn.Name() != "FailNow" && fn.Name() != "FailNowf" {
			return false
		}
	default:
		return false
	}
	// In particular, EventuallyWithT provides an *assert.CollectT which is
	// safe to use here, but passing the outer *testing.T is still a bug.
	t := types.Unalias(info.TypeOf(call.Args[0]))
	if p, ok := t.(*types.Pointer); ok {
		t = types.Unalias(p.Elem())
	}
	named, ok := t.(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == "testing" &&
		slices.Contains([]string{"T", "B", "F", "TB"}, named.Obj().Name())
}
