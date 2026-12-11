package archtest

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "agentd.dev/agentd/"

func packageWithin(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+"/")
}

// TestMicrokernelBoundaries enforces agentd's Arka-inspired micro-kernel,
// plugin isolation, type discipline, domain-neutrality, and file-size invariants.
func TestMicrokernelBoundaries(t *testing.T) {
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}

	internalDir := filepath.Join(repoRoot, "internal")
	fset := token.NewFileSet()

	runtimeNames := discoverSubdirs(t, filepath.Join(internalDir, "runtimes"))
	workspaceNames := discoverSubdirs(t, filepath.Join(internalDir, "workspaces"))
	storageNames := discoverSubdirs(t, filepath.Join(internalDir, "storage"))
	forbiddenPluginLiterals := buildForbiddenLiteralSet(runtimeNames, workspaceNames, storageNames)

	domainLeakRe := regexp.MustCompile(`(?i)\b(devforge|workitem|work_item|release_channel|sprint|squad|aerok)\b|dfg_`)

	err = filepath.WalkDir(internalDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			relDir, _ := filepath.Rel(repoRoot, p)
			relSlash := filepath.ToSlash(relDir)
			// Rule 3b: Never introduce a parallel MemoryStore under internal/store/.
			if strings.HasPrefix(relSlash, "internal/store/") && strings.Contains(strings.ToLower(d.Name()), "memory") {
				t.Errorf("ARCH VIOLATION: parallel MemoryStore directory %s is forbidden; use sqlite.Store", relSlash)
			}
			if strings.HasSuffix(relSlash, "/sqlcgen") {
				return filepath.SkipDir // generated code
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}

		rel, _ := filepath.Rel(repoRoot, p)
		relSlash := filepath.ToSlash(rel)
		pkgRel := filepath.ToSlash(filepath.Dir(rel))
		isPluginManager := packageWithin(pkgRel, "internal/pluginmgr")
		isVault := packageWithin(pkgRel, "internal/vault")
		isStorage := packageWithin(pkgRel, "internal/storage")

		// Rule 8: File size ceiling preventing god-files.
		lines := countLines(t, p)
		maxLines := 450
		if strings.HasPrefix(pkgRel, "internal/runtimes/") {
			maxLines = 900
		}
		if lines > maxLines {
			t.Errorf("SIZE GUARD VIOLATION in %s: %d lines exceeds ceiling of %d; split into cohesive files", relSlash, lines, maxLines)
		}

		// Rule 9: Zero control-plane domain leakage.
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Errorf("read %s: %v", relSlash, err)
			return nil
		}
		if match := domainLeakRe.FindString(string(raw)); match != "" {
			t.Errorf("DOMAIN LEAKAGE VIOLATION in %s: control-plane specific identifier %q is forbidden in agentd", relSlash, match)
		}

		file, err := parser.ParseFile(fset, p, raw, 0)
		if err != nil {
			t.Errorf("parse %s: %v", relSlash, err)
			return nil
		}

		for _, imp := range file.Imports {
			target, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Errorf("parse import in %s: %v", relSlash, err)
				continue
			}

			// Vault access must stay outside the kernel, transport, and offline plugin manager.
			if packageWithin(target, modulePrefix+"internal/vault") &&
				(packageWithin(pkgRel, "internal/spi") || packageWithin(pkgRel, "internal/core") ||
					packageWithin(pkgRel, "internal/transport") || isPluginManager) {
				t.Errorf("ARCH VIOLATION in %s: %s must not import %s", relSlash, pkgRel, target)
			}

			// Rule 1: internal/spi MUST stay a pure contract & registry layer.
			if packageWithin(pkgRel, "internal/spi") {
				for _, forbidden := range []string{
					modulePrefix + "internal/core",
					modulePrefix + "internal/runtimes/",
					modulePrefix + "internal/workspaces/",
					modulePrefix + "internal/storage",
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store/",
					modulePrefix + "internal/app",
					modulePrefix + "internal/pluginmgr",
					modulePrefix + "internal/hooks",
					modulePrefix + "internal/mcpbroker",
					modulePrefix + "internal/telemetry",
					"database/sql",
					"modernc.org/sqlite",
					"connectrpc.com/connect",
				} {
					if strings.HasPrefix(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: spi must not import %s", relSlash, target)
					}
				}
			}

			// Rule 2: internal/core MUST remain agnostic to plugins, transport, and SQL.
			if packageWithin(pkgRel, "internal/core") {
				for _, forbidden := range []string{
					modulePrefix + "internal/runtimes/",
					modulePrefix + "internal/workspaces/",
					modulePrefix + "internal/storage",
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store/",
					modulePrefix + "internal/app",
					modulePrefix + "internal/pluginmgr",
					modulePrefix + "internal/hooks",
					modulePrefix + "internal/mcpbroker",
					modulePrefix + "internal/telemetry",
					"database/sql",
					"modernc.org/sqlite",
					"connectrpc.com/connect",
				} {
					if strings.HasPrefix(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: core micro-kernel must not import %s", relSlash, target)
					}
				}
			}

			// Rule 3: Runtime plugins MUST NOT cross-import each other or touch transport/store/SQL.
			if strings.HasPrefix(pkgRel, "internal/runtimes/") {
				if strings.HasPrefix(target, modulePrefix+"internal/runtimes/") && !strings.HasPrefix(target, modulePrefix+pkgRel) {
					t.Errorf("ARCH VIOLATION in %s: cross-runtime plugin import %s", relSlash, target)
				}
				for _, forbidden := range []string{
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store/",
					modulePrefix + "internal/core",
					"database/sql",
					"modernc.org/sqlite",
				} {
					if strings.HasPrefix(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: runtime plugin must not import %s", relSlash, target)
					}
				}
			}

			// Rule 4: Workspace plugins MUST NOT cross-import each other, runtimes, transport, or store/SQL.
			if strings.HasPrefix(pkgRel, "internal/workspaces/") {
				if strings.HasPrefix(target, modulePrefix+"internal/workspaces/") && !strings.HasPrefix(target, modulePrefix+pkgRel) {
					t.Errorf("ARCH VIOLATION in %s: cross-workspace plugin import %s", relSlash, target)
				}
				for _, forbidden := range []string{
					modulePrefix + "internal/runtimes/",
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store/",
					modulePrefix + "internal/core",
					"database/sql",
					"modernc.org/sqlite",
				} {
					if strings.HasPrefix(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: workspace plugin must not import %s", relSlash, target)
					}
				}
			}

			if isStorage {
				if plugin, _, _ := strings.Cut(strings.TrimPrefix(pkgRel, "internal/storage/"), "/"); pkgRel != "internal/storage" &&
					packageWithin(target, modulePrefix+"internal/storage") &&
					!packageWithin(target, modulePrefix+"internal/storage/"+plugin) {
					t.Errorf("ARCH VIOLATION in %s: cross-storage plugin import %s", relSlash, target)
				}
				for _, forbidden := range []string{
					modulePrefix + "internal/core",
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store",
					modulePrefix + "internal/runtimes",
					modulePrefix + "internal/workspaces",
					"database/sql",
					"modernc.org/sqlite",
				} {
					if packageWithin(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: storage plugin must not import %s", relSlash, target)
					}
				}
			}

			// Rule 5: Transport layer MUST NOT import concrete plugins or SQLite store directly.
			if packageWithin(pkgRel, "internal/transport") {
				for _, forbidden := range []string{
					modulePrefix + "internal/pluginmgr",
					modulePrefix + "internal/runtimes/",
					modulePrefix + "internal/workspaces/",
					modulePrefix + "internal/storage",
					modulePrefix + "internal/store/",
					"database/sql",
					"modernc.org/sqlite",
				} {
					if strings.HasPrefix(target, forbidden) {
						t.Errorf("ARCH VIOLATION in %s: transport must not import %s", relSlash, target)
					}
				}
			}

			// The offline plugin manager and vault must stay independent of the daemon and concrete plugins.
			if isPluginManager || isVault {
				for _, forbidden := range []string{
					modulePrefix + "internal/core",
					modulePrefix + "internal/transport",
					modulePrefix + "internal/store/",
					modulePrefix + "internal/app",
					modulePrefix + "internal/runtimes/",
					modulePrefix + "internal/workspaces/",
					modulePrefix + "internal/hooks",
					"database/sql",
					"modernc.org/sqlite",
					"connectrpc.com/connect",
				} {
					if strings.HasPrefix(target, forbidden) ||
						(isVault && target == strings.TrimSuffix(forbidden, "/")) {
						t.Errorf("ARCH VIOLATION in %s: %s must not import %s", relSlash, pkgRel, target)
					}
				}
			}
			if isVault && packageWithin(target, modulePrefix+"internal/pluginmgr") {
				t.Errorf("ARCH VIOLATION in %s: vault must not import %s", relSlash, target)
			}
		}

		// Rule 6: Zero untyped map[string]any across the guarded packages.
		if pkgRel == "internal/spi" || pkgRel == "internal/core" || pkgRel == "internal/transport" || isPluginManager || isVault || isStorage {
			ast.Inspect(file, func(n ast.Node) bool {
				mt, ok := n.(*ast.MapType)
				if !ok {
					return true
				}
				k, kok := ast.Unparen(mt.Key).(*ast.Ident)
				value := ast.Unparen(mt.Value)
				v, vok := value.(*ast.Ident)
				iface, iok := value.(*ast.InterfaceType)
				if kok && k.Name == "string" && ((vok && v.Name == "any") || (iok && len(iface.Methods.List) == 0)) {
					pos := fset.Position(mt.Pos())
					t.Errorf("TYPE DISCIPLINE VIOLATION in %s:%d: map[string]any is forbidden in %s; use a typed struct", relSlash, pos.Line, pkgRel)
				}
				return true
			})
		}

		// Rule 7: Zero hardcoded plugin branching in agnostic layers.
		if packageWithin(pkgRel, "internal/core") || packageWithin(pkgRel, "internal/transport") || packageWithin(pkgRel, "internal/store/sqlite") {
			checkHardcodedPluginBranches(t, fset, file, relSlash, forbiddenPluginLiterals)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("walk internal/: %v", err)
	}
}

// TestMigrationHygiene enforces strictly sequential migration numbering and bans
// hardcoded SQL CHECK (runtime_id IN (...)) constraints.
func TestMigrationHygiene(t *testing.T) {
	migDir, err := filepath.Abs("../../db/migrations")
	if err != nil {
		t.Fatalf("resolve migrations dir: %v", err)
	}
	entries, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}

	prefixRe := regexp.MustCompile(`^(\d{4})_[a-z0-9_]+\.sql$`)
	runtimeCheckRe := regexp.MustCompile(`(?i)\b(runtime_id|workspace_mode)\b\s+IN\s*\(`)

	var nums []int
	seen := make(map[int]string)

	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		m := prefixRe.FindStringSubmatch(e.Name())
		if m == nil {
			t.Errorf("MIGRATION NAMING VIOLATION: %s must match ^\\d{4}_[a-z0-9_]+\\.sql$", e.Name())
			continue
		}
		num, _ := strconv.Atoi(m[1])
		if prev, dup := seen[num]; dup {
			t.Errorf("MIGRATION SEQUENCE VIOLATION: duplicate migration %04d (%s and %s)", num, prev, e.Name())
		}
		seen[num] = e.Name()
		nums = append(nums, num)

		raw, err := os.ReadFile(filepath.Join(migDir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		if runtimeCheckRe.Match(raw) {
			t.Errorf("SCHEMA EXTENSIBILITY VIOLATION in %s: hardcoded SQL CHECK (runtime_id/workspace_mode IN (...)) is forbidden; validate via spi registries", e.Name())
		}
	}

	sort.Ints(nums)
	for i, n := range nums {
		expected := i + 1
		if n != expected {
			t.Errorf("MIGRATION SEQUENCE GAP: expected %04d, got %04d", expected, n)
		}
	}
}

func discoverSubdirs(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names
}

func buildForbiddenLiteralSet(pluginDirs ...[]string) map[string]struct{} {
	set := map[string]struct{}{
		"gemini":       {},
		"qwen":         {},
		"opencode":     {},
		"antigravity":  {},
		"kimi":         {},
		"grok":         {},
		"devin":        {},
		"codebuddy":    {},
		"local_dir":    {},
		"git_worktree": {},
	}
	for _, names := range pluginDirs {
		for _, name := range names {
			set[name] = struct{}{}
		}
	}
	return set
}

func checkHardcodedPluginBranches(t *testing.T, fset *token.FileSet, file *ast.File, relSlash string, forbidden map[string]struct{}) {
	t.Helper()
	ast.Inspect(file, func(n ast.Node) bool {
		switch stmt := n.(type) {
		case *ast.CaseClause:
			for _, expr := range stmt.List {
				if lit, ok := stringLiteral(expr); ok {
					if _, banned := forbidden[lit]; banned {
						pos := fset.Position(expr.Pos())
						t.Errorf("EXTENSIBILITY VIOLATION in %s:%d: hardcoded plugin branch %q is forbidden; dispatch via spi registries", relSlash, pos.Line, lit)
					}
				}
			}
		case *ast.BinaryExpr:
			if stmt.Op == token.EQL || stmt.Op == token.NEQ {
				for _, side := range []ast.Expr{stmt.X, stmt.Y} {
					if lit, ok := stringLiteral(side); ok {
						if _, banned := forbidden[lit]; banned {
							pos := fset.Position(side.Pos())
							t.Errorf("EXTENSIBILITY VIOLATION in %s:%d: hardcoded plugin comparison %q is forbidden; dispatch via spi registries", relSlash, pos.Line, lit)
						}
					}
				}
			}
		}
		return true
	})
}

func stringLiteral(expr ast.Expr) (string, bool) {
	bl, ok := expr.(*ast.BasicLit)
	if !ok || bl.Kind != token.STRING {
		return "", false
	}
	v, err := strconv.Unquote(bl.Value)
	if err != nil {
		return "", false
	}
	return v, true
}

func countLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	lines := 0
	for sc.Scan() {
		lines++
	}
	return lines
}
