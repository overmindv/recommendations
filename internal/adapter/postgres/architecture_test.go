package postgres

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestRuntimeSQLUsesJetStatements(t *testing.T) {
	t.Parallel()

	files := token.NewFileSet()
	err := filepath.WalkDir("../..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && entry.Name() == "generated" {
			return filepath.SkipDir
		}
		if entry.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, parseErr := parser.ParseFile(files, path, nil, 0)
		if parseErr != nil {
			return parseErr
		}

		adapter := ""
		for _, imported := range file.Imports {
			if imported.Path.Value == `"github.com/overmindv/recommendations/internal/adapter/postgres"` {
				adapter = "postgres"
				if imported.Name != nil {
					adapter = imported.Name.Name
				}
			}
		}
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			method, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}

			if qualifier, ok := method.X.(*ast.Ident); ok && qualifier.Name == adapter {
				return true
			}
			name := method.Sel.Name
			position := files.Position(call.Pos())
			switch name {
			case "RawStatement", "DebugSql", "NewTable":
				t.Errorf("%s: %s bypasses generated Jet statements", position, name)
			default:
				if filepath.Base(path) != "pgx.go" && executesRawSQL(name, len(call.Args)) {
					t.Errorf("%s: execute SQL through the pgx adapter", position)
				}
				if strings.HasPrefix(name, "Raw") && len(call.Args) > 0 {
					checkRawExpression(t, position, call.Args[0])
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

func executesRawSQL(method string, args int) bool {
	switch method {
	case "Queue":
		return args >= 1
	case "Exec", "Query", "QueryRow", "CopyFrom":
		// У результатов batch Exec/QueryRow без SQL или с callback.
		return args >= 2
	default:
		return false
	}
}

func TestRawSQLExecutionDistinguishesQueueFromCallbacks(t *testing.T) {
	t.Parallel()

	for source, want := range map[string]bool{
		`batch.Queue("DELETE FROM sample")`: true,
		`batch.Queue(query, arg)`:           true,
		`tx.Exec(ctx, query)`:               true,
		`queued.Exec(check)`:                false,
		`queued.QueryRow(scan)`:             false,
		`results.Exec()`:                    false,
	} {
		expression, err := parser.ParseExpr(source)
		if err != nil {
			t.Fatal(err)
		}
		call := expression.(*ast.CallExpr)
		method := call.Fun.(*ast.SelectorExpr)
		if got := executesRawSQL(method.Sel.Name, len(call.Args)); got != want {
			t.Errorf("%s: raw SQL = %t, want %t", source, got, want)
		}
	}
}

func checkRawExpression(t *testing.T, position token.Position, expression ast.Expr) {
	t.Helper()
	literal, ok := expression.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		t.Errorf("%s: raw SQL fragment must be a fixed expression", position)

		return
	}
	value, err := strconv.Unquote(literal.Value)
	if err != nil {
		t.Fatal(err)
	}
	words := strings.Fields(strings.ToUpper(value))
	if len(words) == 0 {
		return
	}
	switch words[0] {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "CREATE", "ALTER", "DROP":
		t.Errorf("%s: raw SQL fragment contains a statement", position)
	}
}
