package asyncassert_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/rules/go/analyzer/asyncassert"
	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Type-check the fixture in memory so the test doesn't need a host Go SDK.
type packages map[string]*types.Package

func (p packages) Import(path string) (*types.Package, error) {
	if pkg := p[path]; pkg != nil {
		return pkg, nil
	}
	return nil, fmt.Errorf("unknown import %q", path)
}

func TestAsyncAssertions(t *testing.T) {
	fset := token.NewFileSet()
	imports := packages{}
	cfg := types.Config{Importer: imports}
	for path, src := range map[string]string{
		"testing": `package testing
			type T struct{}
			type TB interface{ FailNow() }
			func (*T) Run(string, func(*T)) {}`,
		"github.com/stretchr/testify/assert": `package assert
			type CollectT struct{}
			func FailNow(any, string) {}
			func True(any, bool) bool { return true }
			func Never(any, func() bool, int, int) bool { return true }`,
		"github.com/stretchr/testify/require": `package require
			type Assertions struct{}
			func (*Assertions) Eventually(func() bool, int, int) {}
			func NoError(any, error) {}
			func Eventually(any, func() bool, int, int) {}
			func EventuallyWithT(any, any, int, int) {}`,
	} {
		file, err := parser.ParseFile(fset, path+".go", src, parser.SkipObjectResolution)
		require.NoError(t, err)
		imports[path], err = cfg.Check(path, fset, []*ast.File{file}, nil)
		require.NoError(t, err)
	}

	// Cover actual execution, not just lexical nesting. Each marker denotes
	// one expected diagnostic, even if a helper is reachable multiple ways.
	var files []*ast.File
	want := make(map[token.Position]string)
	for filename, src := range map[string]string{
		"helpers.go": `package example
import (
	"testing"
	r "github.com/stretchr/testify/require"
)
type spy[T any] struct{}
func (spy[T]) read(t *testing.T) bool {
	r.NoError(t, nil) // want require.NoError
	return true
}
func syncOnly(t *testing.T) error {
	r.NoError(t, nil)
	return nil
}`,
		"example_test.go": `package example
import (
	"testing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)
func poll(tb testing.TB, a *require.Assertions) {
	a.Eventually(func() bool {
		require.NoError(tb, nil) // want require.NoError
		return true
	}, 10, 1)
	(*require.Assertions).Eventually(a, func() bool {
		require.NoError(tb, nil) // want require.NoError
		return true
	}, 10, 1)
}
func TestExample(t *testing.T) {
	go require.NoError(t, syncOnly(t)) // want require.NoError
	go func() {
		assert.FailNow(t, "failed") // want assert.FailNow
		assert.True(t, true)
		go require.NoError(t, nil) // want require.NoError
		t.Run("child", func(t *testing.T) { require.NoError(t, nil) })
	}()
	require.Eventually(t, func() bool {
		require.NoError(t, nil) // want require.NoError
		return true
	}, 10, 1)
	check := func() bool { return spy[int]{}.read(t) }
	require.Eventually(t, check, 10, 1)
	assert.Never(t, func() bool { return check() }, 10, 1)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, nil)
		require.NoError(t, nil) // want require.NoError
	}, 10, 1)
	var worker = func() {
		require.NoError(t, nil) // want require.NoError
	}
	go worker()
	var checkSync = func() bool { require.NoError(t, nil); return true }
	checkSync = func() bool { return false }
	require.Eventually(t, checkSync, 10, 1)
	byPointer := func() bool { require.NoError(t, nil); return true }
	p := &byPointer
	*p = checkSync
	require.Eventually(t, byPointer, 10, 1)
	byRange := func() bool { require.NoError(t, nil); return true }
	for _, byRange = range []func() bool{checkSync} {}
	require.Eventually(t, byRange, 10, 1)
}`,
	} {
		file, err := parser.ParseFile(fset, filename, src, parser.ParseComments|parser.SkipObjectResolution)
		require.NoError(t, err)
		files = append(files, file)
		for _, comment := range file.Comments {
			pos := fset.Position(comment.Pos())
			pos.Column, pos.Offset = 0, 0
			if name, ok := strings.CutPrefix(comment.Text(), "want "); ok {
				want[pos] = strings.TrimSpace(name)
			}
		}
	}

	info := &types.Info{
		Types:      make(map[ast.Expr]types.TypeAndValue),
		Uses:       make(map[*ast.Ident]types.Object),
		Defs:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	pkg, err := cfg.Check("example", fset, files, info)
	require.NoError(t, err)
	_, err = asyncassert.Analyzer.Run(&analysis.Pass{
		Fset: fset, Files: files, Pkg: pkg, TypesInfo: info,
		ResultOf: map[*analysis.Analyzer]any{inspect.Analyzer: inspector.New(files)},
		Report: func(d analysis.Diagnostic) {
			pos := fset.Position(d.Pos)
			pos.Column, pos.Offset = 0, 0
			require.Contains(t, want, pos, "unexpected diagnostic: %s", d.Message)
			require.Contains(t, d.Message, want[pos])
			delete(want, pos)
		},
	})
	require.NoError(t, err)
	require.Empty(t, want, "missing diagnostics")
}
