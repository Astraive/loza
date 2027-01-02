package httpserver

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/auth"
)

type markdownTable struct {
	StartLine int
	Headers   []string
	Rows      [][]string
}

type documentedRoute struct {
	Line          int
	Route         string
	Method        string
	Scope         string
	RoutePerm     string
	CollectorPerm string
	Description   string
}

type codeRoute struct {
	Method        string
	Pattern       string
	Scope         string // "data", "global", "public", "metrics"
	RoutePerm     string
	CollectorPerm string
}

func authDocsRepoRoot(t *testing.T) string {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", "..", ".."))
}

func splitMarkdownRow(line string) []string {
	trimmed := strings.TrimSpace(line)
	trimmed = strings.TrimPrefix(trimmed, "|")
	trimmed = strings.TrimSuffix(trimmed, "|")
	parts := strings.Split(trimmed, "|")
	cells := make([]string, len(parts))
	for i, part := range parts {
		cells[i] = strings.TrimSpace(part)
	}
	return cells
}

func stripBackticks(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '`' && s[len(s)-1] == '`' {
		return s[1 : len(s)-1]
	}
	return s
}

func isMarkdownSeparatorRow(cells []string) bool {
	if len(cells) == 0 {
		return false
	}
	for _, cell := range cells {
		c := strings.TrimSpace(cell)
		if c == "" {
			return false
		}
		for _, r := range c {
			if r != '-' && r != ':' {
				return false
			}
		}
	}
	return true
}

func parseAllMarkdownTables(t *testing.T, relPath, markdown string) []markdownTable {
	t.Helper()
	lines := strings.Split(strings.ReplaceAll(markdown, "\r\n", "\n"), "\n")
	var tables []markdownTable
	inCodeBlock := false

	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if strings.HasPrefix(trimmed, "```") {
			inCodeBlock = !inCodeBlock
			continue
		}
		if inCodeBlock || !strings.HasPrefix(trimmed, "|") {
			continue
		}
		if i+1 >= len(lines) || !strings.HasPrefix(strings.TrimSpace(lines[i+1]), "|") {
			continue
		}
		headers := splitMarkdownRow(lines[i])
		sep := splitMarkdownRow(lines[i+1])
		if !isMarkdownSeparatorRow(sep) {
			continue
		}
		if len(sep) != len(headers) {
			t.Errorf("%s:%d: table separator has %d columns, header has %d", relPath, i+2, len(sep), len(headers))
		}
		tbl := markdownTable{
			StartLine: i + 1,
			Headers:   headers,
		}
		j := i + 2
		for j < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[j]), "|") {
			row := splitMarkdownRow(lines[j])
			if len(row) != len(headers) {
				t.Errorf("%s:%d: table row has %d columns, header at line %d has %d: %s",
					relPath, j+1, len(row), i+1, len(headers), lines[j])
			}
			tbl.Rows = append(tbl.Rows, row)
			j++
		}
		tables = append(tables, tbl)
		i = j - 1
	}
	return tables
}

func extractMarkdownHeadingSection(markdown, heading string) string {
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")
	level := 0
	for _, ch := range heading {
		if ch == '#' {
			level++
		} else {
			break
		}
	}
	inSection := false
	var out []string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == heading {
			inSection = true
			continue
		}
		if inSection && strings.HasPrefix(trimmed, "#") {
			curLevel := 0
			for _, ch := range trimmed {
				if ch == '#' {
					curLevel++
				} else {
					break
				}
			}
			if curLevel > 0 && curLevel <= level && len(trimmed) > curLevel && trimmed[curLevel] == ' ' {
				break
			}
		}
		if inSection {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

func parseRolesAndPermissionsFromSource(t *testing.T, repoRoot string) ([]auth.Role, []auth.Permission) {
	t.Helper()
	rolesPath := filepath.Join(repoRoot, "collector", "internal", "auth", "roles.go")
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rolesPath, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", rolesPath, err)
	}

	var roles []auth.Role
	var perms []auth.Permission
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			typeIdent, ok := vs.Type.(*ast.Ident)
			if !ok {
				continue
			}
			for _, val := range vs.Values {
				lit, ok := val.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				unquoted, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("unquote %s: %v", lit.Value, err)
				}
				switch typeIdent.Name {
				case "Role":
					roles = append(roles, auth.Role(unquoted))
				case "Permission":
					perms = append(perms, auth.Permission(unquoted))
				}
			}
		}
	}

	if len(roles) == 0 {
		t.Fatal("failed to parse Role constants from collector/internal/auth/roles.go")
	}
	if len(perms) == 0 {
		t.Fatal("failed to parse Permission constants from collector/internal/auth/roles.go")
	}
	return roles, perms
}

func stringLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return s, true
}

func parseBuildMuxRoutesFromSource(t *testing.T, repoRoot string) []codeRoute {
	t.Helper()
	serverPath := filepath.Join(repoRoot, "collector", "server", "http", "server.go")
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, serverPath, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", serverPath, err)
	}

	var buildMuxFn *ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Name.Name == "BuildMux" {
			buildMuxFn = fn
			break
		}
	}
	if buildMuxFn == nil {
		t.Fatal("BuildMux function not found in collector/server/http/server.go")
	}

	var routes []codeRoute
	ast.Inspect(buildMuxFn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		fnIdent, ok := call.Fun.(*ast.Ident)
		if !ok {
			return true
		}
		switch fnIdent.Name {
		case "dataRoute", "globalRoute":
			if len(call.Args) != 5 {
				return true
			}
			method, okM := stringLiteral(call.Args[0])
			pattern, okP := stringLiteral(call.Args[1])
			routePerm, okRP := stringLiteral(call.Args[3])
			collectorPerm, okCP := stringLiteral(call.Args[4])
			if !okM || !okP || !okRP || !okCP {
				// Skip configurable paths such as dataRoute("POST", ingestPath, ...)
				return true
			}
			scope := "data"
			if fnIdent.Name == "globalRoute" {
				scope = "global"
			}
			routes = append(routes, codeRoute{
				Method:        method,
				Pattern:       pattern,
				Scope:         scope,
				RoutePerm:     routePerm,
				CollectorPerm: collectorPerm,
			})
		case "registerDataRoute":
			if len(call.Args) != 6 {
				return true
			}
			method, okM := stringLiteral(call.Args[0])
			pattern, okP := stringLiteral(call.Args[1])
			routePerm, okRP := stringLiteral(call.Args[4])
			collectorPerm, okCP := stringLiteral(call.Args[5])
			if !okM || !okP || !okRP || !okCP {
				// Skip wrapper calls inside dataRoute/globalRoute helpers.
				return true
			}
			routes = append(routes, codeRoute{
				Method:        method,
				Pattern:       pattern,
				Scope:         "data",
				RoutePerm:     routePerm,
				CollectorPerm: collectorPerm,
			})
		case "registerFunc":
			if len(call.Args) != 2 {
				return true
			}
			methodPattern, okMP := stringLiteral(call.Args[0])
			if !okMP {
				return true
			}
			parts := strings.SplitN(methodPattern, " ", 2)
			if len(parts) != 2 {
				return true
			}
			routes = append(routes, codeRoute{
				Method:        parts[0],
				Pattern:       parts[1],
				Scope:         "public",
				RoutePerm:     "",
				CollectorPerm: "",
			})
		case "register":
			// Match: register("GET "+metricsPath, protect(metricsHandler, "events:read"))
			if len(call.Args) != 2 {
				return true
			}
			bin, ok := call.Args[0].(*ast.BinaryExpr)
			if !ok || bin.Op != token.ADD {
				return true
			}
			prefix, okPrefix := stringLiteral(bin.X)
			ident, okIdent := bin.Y.(*ast.Ident)
			if !okPrefix || !okIdent || ident.Name != "metricsPath" {
				return true
			}
			protectCall, ok := call.Args[1].(*ast.CallExpr)
			if !ok {
				return true
			}
			protectIdent, ok := protectCall.Fun.(*ast.Ident)
			if !ok || protectIdent.Name != "protect" || len(protectCall.Args) != 2 {
				return true
			}
			perm, okPerm := stringLiteral(protectCall.Args[1])
			if !okPerm {
				return true
			}
			routes = append(routes, codeRoute{
				Method:        strings.TrimSpace(prefix),
				Pattern:       "/metrics",
				Scope:         "metrics",
				RoutePerm:     perm,
				CollectorPerm: "",
			})
		}
		return true
	})

	if len(routes) == 0 {
		t.Fatal("failed to extract any routes from BuildMux in collector/server/http/server.go")
	}
	return routes
}

var pathParamRe = regexp.MustCompile(`\{[^}]+\}`)

func samplePath(pattern string) string {
	return pathParamRe.ReplaceAllString(pattern, "sample")
}

func TestAuthorizationDocsTablesHaveUniformColumns(t *testing.T) {
	repoRoot := authDocsRepoRoot(t)
	raw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "authorization.md"))
	if err != nil {
		t.Fatalf("read docs/authorization.md: %v", err)
	}
	tables := parseAllMarkdownTables(t, "docs/authorization.md", string(raw))
	if len(tables) < 4 {
		t.Fatalf("expected at least 4 markdown tables in docs/authorization.md, found %d", len(tables))
	}
}

func TestAuthorizationDocsRolesAndPermissionsParity(t *testing.T) {
	repoRoot := authDocsRepoRoot(t)
	codeRoles, codePerms := parseRolesAndPermissionsFromSource(t, repoRoot)

	raw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "authorization.md"))
	if err != nil {
		t.Fatalf("read docs/authorization.md: %v", err)
	}
	doc := string(raw)

	// 1. Verify no unimplemented permission claims remain.
	for _, forbidden := range []string{"profiles:write", "attachments:write"} {
		if strings.Contains(doc, forbidden) {
			t.Errorf("docs/authorization.md contains unimplemented permission claim %q", forbidden)
		}
	}

	// 2. Verify Roles Matrix table matches all Role and Permission constants and Role.HasPermission.
	matrixSection := extractMarkdownHeadingSection(doc, "### Roles Matrix")
	if matrixSection == "" {
		t.Fatal("docs/authorization.md: missing '### Roles Matrix' section")
	}
	matrixTables := parseAllMarkdownTables(t, "docs/authorization.md (Roles Matrix)", matrixSection)
	if len(matrixTables) != 1 {
		t.Fatalf("docs/authorization.md: expected 1 table in '### Roles Matrix', got %d", len(matrixTables))
	}
	matrix := matrixTables[0]
	if len(matrix.Headers) < 2 || matrix.Headers[0] != "Role" {
		t.Fatalf("docs/authorization.md: Roles Matrix first column must be 'Role', got %v", matrix.Headers)
	}

	docPermSet := make(map[auth.Permission]int, len(matrix.Headers)-1)
	for col := 1; col < len(matrix.Headers); col++ {
		perm := auth.Permission(stripBackticks(matrix.Headers[col]))
		if _, dup := docPermSet[perm]; dup {
			t.Errorf("docs/authorization.md: duplicate permission column %q in Roles Matrix", perm)
		}
		docPermSet[perm] = col
	}

	codePermSet := make(map[auth.Permission]bool, len(codePerms))
	for _, p := range codePerms {
		codePermSet[p] = true
		if _, ok := docPermSet[p]; !ok {
			t.Errorf("docs/authorization.md: Roles Matrix is missing permission column %q from collector/internal/auth/roles.go", p)
		}
	}
	for p := range docPermSet {
		if !codePermSet[p] {
			t.Errorf("docs/authorization.md: Roles Matrix lists unknown permission column %q not in collector/internal/auth/roles.go", p)
		}
	}

	docRoleSet := make(map[auth.Role]bool, len(matrix.Rows))
	for _, row := range matrix.Rows {
		if len(row) != len(matrix.Headers) {
			continue
		}
		role := auth.Role(stripBackticks(row[0]))
		if docRoleSet[role] {
			t.Errorf("docs/authorization.md: duplicate role row %q in Roles Matrix", role)
		}
		docRoleSet[role] = true
		if !auth.IsKnownRole(role) {
			t.Errorf("docs/authorization.md: Roles Matrix lists unknown role %q", role)
			continue
		}
		for col := 1; col < len(matrix.Headers); col++ {
			perm := auth.Permission(stripBackticks(matrix.Headers[col]))
			cell := strings.TrimSpace(row[col])
			if cell != "" && cell != "x" {
				t.Errorf("docs/authorization.md: Roles Matrix cell (%s, %s) has unexpected value %q (want \"x\" or empty)", role, perm, cell)
			}
			got := cell == "x"
			want := role.HasPermission(perm)
			if got != want {
				t.Errorf("docs/authorization.md: Roles Matrix mismatch for role %q permission %q: doc=%t, roles.go=%t", role, perm, got, want)
			}
		}
	}

	for _, r := range codeRoles {
		if !docRoleSet[r] {
			t.Errorf("docs/authorization.md: Roles Matrix is missing role %q from collector/internal/auth/roles.go", r)
		}
	}

	// 3. Verify Permissions Reference table covers all 17 permissions with no extras.
	permSection := extractMarkdownHeadingSection(doc, "## Permissions Reference")
	if permSection == "" {
		t.Fatal("docs/authorization.md: missing '## Permissions Reference' section")
	}
	permTables := parseAllMarkdownTables(t, "docs/authorization.md (Permissions Reference)", permSection)
	if len(permTables) != 1 {
		t.Fatalf("docs/authorization.md: expected 1 table in '## Permissions Reference', got %d", len(permTables))
	}
	refPermSet := make(map[auth.Permission]bool, len(permTables[0].Rows))
	for _, row := range permTables[0].Rows {
		if len(row) == 0 {
			continue
		}
		p := auth.Permission(stripBackticks(row[0]))
		if refPermSet[p] {
			t.Errorf("docs/authorization.md: duplicate permission %q in Permissions Reference", p)
		}
		refPermSet[p] = true
		if !codePermSet[p] {
			t.Errorf("docs/authorization.md: Permissions Reference lists unknown permission %q", p)
		}
	}
	for _, p := range codePerms {
		if !refPermSet[p] {
			t.Errorf("docs/authorization.md: Permissions Reference is missing permission %q", p)
		}
	}
}

func TestAuthorizationDocsRoutesParity(t *testing.T) {
	repoRoot := authDocsRepoRoot(t)
	codeRoutes := parseBuildMuxRoutesFromSource(t, repoRoot)

	raw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "authorization.md"))
	if err != nil {
		t.Fatalf("read docs/authorization.md: %v", err)
	}
	doc := string(raw)

	routeSection := extractMarkdownHeadingSection(doc, "## Route-Level Permissions")
	if routeSection == "" {
		t.Fatal("docs/authorization.md: missing '## Route-Level Permissions' section")
	}
	routeTables := parseAllMarkdownTables(t, "docs/authorization.md (Route-Level Permissions)", routeSection)
	if len(routeTables) != 1 {
		t.Fatalf("docs/authorization.md: expected 1 table in '## Route-Level Permissions', got %d", len(routeTables))
	}
	tbl := routeTables[0]
	if len(tbl.Headers) != 6 {
		t.Fatalf("docs/authorization.md: Route-Level Permissions table expected 6 columns (Route, Method, Scope, Legacy Permission, Canonical Permission, Description), got %d: %v", len(tbl.Headers), tbl.Headers)
	}

	normalizePermCell := func(cell string) string {
		s := stripBackticks(cell)
		switch s {
		case "*(public)*", "*(root-only)*", "—", "-":
			return ""
		default:
			return s
		}
	}

	docRouteMap := make(map[string]documentedRoute, len(tbl.Rows))
	for i, row := range tbl.Rows {
		if len(row) != 6 {
			continue
		}
		dr := documentedRoute{
			Line:          tbl.StartLine + 2 + i,
			Route:         stripBackticks(row[0]),
			Method:        stripBackticks(row[1]),
			Scope:         stripBackticks(row[2]),
			RoutePerm:     normalizePermCell(row[3]),
			CollectorPerm: normalizePermCell(row[4]),
			Description:   row[5],
		}
		key := dr.Method + " " + dr.Route
		if _, dup := docRouteMap[key]; dup {
			t.Errorf("docs/authorization.md: duplicate route %q in Route-Level Permissions table", key)
		}
		docRouteMap[key] = dr
	}

	codeRouteMap := make(map[string]codeRoute, len(codeRoutes))
	for _, cr := range codeRoutes {
		key := cr.Method + " " + cr.Pattern
		codeRouteMap[key] = cr
		dr, ok := docRouteMap[key]
		if !ok {
			t.Errorf("docs/authorization.md: Route-Level Permissions table is missing built-in route %q (scope=%s, routePerm=%q, collectorPerm=%q)",
				key, cr.Scope, cr.RoutePerm, cr.CollectorPerm)
			continue
		}
		if dr.Scope != cr.Scope {
			t.Errorf("docs/authorization.md: route %q scope = %q, want %q", key, dr.Scope, cr.Scope)
		}
		if dr.RoutePerm != cr.RoutePerm {
			t.Errorf("docs/authorization.md: route %q legacy routePerm = %q, want %q", key, dr.RoutePerm, cr.RoutePerm)
		}
		if dr.CollectorPerm != cr.CollectorPerm {
			t.Errorf("docs/authorization.md: route %q canonical collectorPerm = %q, want %q", key, dr.CollectorPerm, cr.CollectorPerm)
		}
		if cr.Scope == "global" && !strings.Contains(dr.Description, "scoped_operation_unsupported") {
			t.Errorf("docs/authorization.md: global route %q description must mention scoped_operation_unsupported", key)
		}
	}

	for key := range docRouteMap {
		if _, ok := codeRouteMap[key]; !ok {
			t.Errorf("docs/authorization.md: Route-Level Permissions table documents unknown route %q not registered by BuildMux", key)
		}
	}

	// Runtime verification against BuildMux for every route.
	var lastRoutePerm string
	var lastCollectorPerm string
	var sawProtect bool
	var sawCollectorProtect bool

	protect := func(next http.Handler, perm string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawProtect = true
			lastRoutePerm = perm
			next.ServeHTTP(w, r)
		})
	}
	collectorProtect := func(next http.Handler, perm string, _ CollectorResolver, _ CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawCollectorProtect = true
			lastCollectorPerm = perm
			next.ServeHTTP(w, r)
		})
	}

	handlers := &routeTestHandlers{}
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	tailWSHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux := BuildMux("", "", "", "/metrics", true, metricsHandler, tailWSHandler, handlers, protect, collectorProtect, "default")

	resetProbe := func() {
		sawProtect = false
		sawCollectorProtect = false
		lastRoutePerm = ""
		lastCollectorPerm = ""
	}

	assertScopedUnsupported := func(t *testing.T, label string, rec *httptest.ResponseRecorder) {
		t.Helper()
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want %d", label, rec.Code, http.StatusBadRequest)
			return
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Errorf("%s: invalid JSON body %q: %v", label, rec.Body.String(), err)
			return
		}
		if body["error"] != "scoped_operation_unsupported" {
			t.Errorf("%s: error = %q, want %q", label, body["error"], "scoped_operation_unsupported")
		}
	}

	for _, cr := range codeRoutes {
		key := cr.Method + " " + cr.Pattern
		path := samplePath(cr.Pattern)
		canonicalPath := "/collectors/payments" + path

		switch cr.Scope {
		case "public":
			resetProbe()
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(cr.Method, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("runtime probe %s: status = %d, want 200", key, rec.Code)
			}
			if sawProtect || sawCollectorProtect {
				t.Errorf("runtime probe %s: public route must not invoke auth middleware", key)
			}

		case "metrics":
			resetProbe()
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(cr.Method, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("runtime probe %s: status = %d, want 200", key, rec.Code)
			}
			if !sawProtect || lastRoutePerm != cr.RoutePerm {
				t.Errorf("runtime probe %s: protect perm = %q (called=%t), want %q", key, lastRoutePerm, sawProtect, cr.RoutePerm)
			}
			if sawCollectorProtect {
				t.Errorf("runtime probe %s: metrics route must not invoke collectorProtect", key)
			}
			recCanonical := httptest.NewRecorder()
			mux.ServeHTTP(recCanonical, httptest.NewRequest(cr.Method, canonicalPath, nil))
			if recCanonical.Code != http.StatusNotFound {
				t.Errorf("runtime probe canonical %s: status = %d, want 404", canonicalPath, recCanonical.Code)
			}

		case "data":
			// Legacy root path
			resetProbe()
			recLegacy := httptest.NewRecorder()
			mux.ServeHTTP(recLegacy, httptest.NewRequest(cr.Method, path, nil))
			if recLegacy.Code != http.StatusOK {
				t.Errorf("runtime probe legacy %s: status = %d, want 200", key, recLegacy.Code)
			}
			if !sawProtect || lastRoutePerm != cr.RoutePerm {
				t.Errorf("runtime probe legacy %s: routePerm = %q (called=%t), want %q", key, lastRoutePerm, sawProtect, cr.RoutePerm)
			}
			if !sawCollectorProtect || lastCollectorPerm != cr.CollectorPerm {
				t.Errorf("runtime probe legacy %s: collectorPerm = %q (called=%t), want %q", key, lastCollectorPerm, sawCollectorProtect, cr.CollectorPerm)
			}

			// Canonical path
			resetProbe()
			recCanonical := httptest.NewRecorder()
			mux.ServeHTTP(recCanonical, httptest.NewRequest(cr.Method, canonicalPath, nil))
			if recCanonical.Code != http.StatusOK {
				t.Errorf("runtime probe canonical %s: status = %d, want 200", key, recCanonical.Code)
			}
			if sawProtect {
				t.Errorf("runtime probe canonical %s: canonical route must not invoke legacy protect", key)
			}
			if !sawCollectorProtect || lastCollectorPerm != cr.CollectorPerm {
				t.Errorf("runtime probe canonical %s: collectorPerm = %q (called=%t), want %q", key, lastCollectorPerm, sawCollectorProtect, cr.CollectorPerm)
			}

		case "global":
			// Legacy root path with unscoped principal succeeds.
			resetProbe()
			recUnscoped := httptest.NewRecorder()
			mux.ServeHTTP(recUnscoped, httptest.NewRequest(cr.Method, path, nil))
			if recUnscoped.Code != http.StatusOK {
				t.Errorf("runtime probe global unscoped %s: status = %d, want 200", key, recUnscoped.Code)
			}
			if !sawProtect || lastRoutePerm != cr.RoutePerm {
				t.Errorf("runtime probe global unscoped %s: routePerm = %q (called=%t), want %q", key, lastRoutePerm, sawProtect, cr.RoutePerm)
			}
			if !sawCollectorProtect || lastCollectorPerm != cr.CollectorPerm {
				t.Errorf("runtime probe global unscoped %s: collectorPerm = %q (called=%t), want %q", key, lastCollectorPerm, sawCollectorProtect, cr.CollectorPerm)
			}

			// Legacy root path with CollectorGrants principal returns 400 scoped_operation_unsupported.
			resetProbe()
			reqScoped := httptest.NewRequest(cr.Method, path, nil)
			reqScoped = reqScoped.WithContext(auth.WithAuthContext(reqScoped.Context(), &auth.AuthContext{
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "payments",
					Environments: []string{"prod"},
					Permissions:  map[auth.Permission]bool{auth.Permission(cr.CollectorPerm): true},
				}},
			}))
			recScoped := httptest.NewRecorder()
			mux.ServeHTTP(recScoped, reqScoped)
			assertScopedUnsupported(t, "runtime probe global CollectorGrants "+key, recScoped)

			// Canonical path returns 400 scoped_operation_unsupported.
			resetProbe()
			recCanonical := httptest.NewRecorder()
			mux.ServeHTTP(recCanonical, httptest.NewRequest(cr.Method, canonicalPath, nil))
			assertScopedUnsupported(t, "runtime probe global canonical "+key, recCanonical)
			if !sawCollectorProtect || lastCollectorPerm != cr.CollectorPerm {
				t.Errorf("runtime probe global canonical %s: collectorPerm = %q (called=%t), want %q", key, lastCollectorPerm, sawCollectorProtect, cr.CollectorPerm)
			}
		}
	}
}

func TestAuthorizationDocsScopedOperationsGuidance(t *testing.T) {
	repoRoot := authDocsRepoRoot(t)
	requiredSnippets := []string{
		"/collectors/{collector}/",
		"CollectorGrants",
		"routePerm",
		"collectorPerm",
		"scoped_operation_unsupported",
	}

	for _, relPath := range []string{"docs/authorization.md", "skills/loza-authentication.md"} {
		raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		content := string(raw)
		for _, snippet := range requiredSnippets {
			if !strings.Contains(content, snippet) {
				t.Errorf("%s: missing required scoped-authorization documentation snippet %q", relPath, snippet)
			}
		}
	}
}
