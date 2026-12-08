// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

// Tests of the privacy-safe gin engine (identical file in every NF fork of this project). All
// identifiers are SYNTHETIC sentinels.

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

const (
	sentSupi = "imsi-001019999999931"
	sentSuci = "suci-0-001-01-0000-0-0-9999999932"
	sentGuti = "5g-guti-00101cafe019999999933"
	sentUeIP = "198.51.100.234"
)

var sentinels = []string{sentSupi, "9999999931", sentSuci, "9999999932", sentGuti, "9999999933", sentUeIP}

// exercise sends real HTTP requests through an engine built by newEngine and returns the log text.
func exercise(t *testing.T, newEngine func(*zap.SugaredLogger) *gin.Engine) (string, []observer.LoggedEntry) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	core, logs := observer.New(zapcore.DebugLevel)
	r := newEngine(zap.New(core).Sugar())
	r.GET("/nudm-sdm/v2/:supi/am-data", func(c *gin.Context) { c.Status(http.StatusOK) })
	r.PUT("/nausf-auth/v1/ue-authentications/:authCtxId/5g-aka-confirmation", func(c *gin.Context) {
		// An error response whose error text names the subscriber (as handlers do).
		_ = c.Error(errors.New("context for " + c.Param("authCtxId") + " not found")) //nolint:errcheck
		c.JSON(http.StatusNotFound, gin.H{"cause": "CONTEXT_NOT_FOUND"})
	})
	r.GET("/namf-comm/v1/ue-contexts/:ueContextId/*rest", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	r.GET("/panic/:ueIp", func(c *gin.Context) { panic("lookup of " + c.Param("ueIp") + " failed") })
	for _, req := range []struct{ method, path string }{
		{http.MethodGet, "/nudm-sdm/v2/" + sentSupi + "/am-data?plmn-id=00101&supi=" + sentSupi + "&ue-ip=" + sentUeIP},
		{http.MethodPut, "/nausf-auth/v1/ue-authentications/" + sentSuci + "/5g-aka-confirmation"},
		{http.MethodGet, "/namf-comm/v1/ue-contexts/" + sentGuti + "/n1-n2-messages/" + sentSupi},
		{http.MethodGet, "/panic/" + sentUeIP},
		{http.MethodPost, "/unknown/" + sentSupi + "/x?guti=" + sentGuti},
	} {
		rq := httptest.NewRequestWithContext(context.Background(), req.method, req.path, nil)
		rq.Header.Set("Authorization", "Bearer "+sentSupi)
		r.ServeHTTP(httptest.NewRecorder(), rq)
	}
	var b strings.Builder
	for _, e := range logs.All() {
		b.WriteString(e.Message + "\n")
		for _, f := range e.Context {
			b.WriteString(f.Key + "=" + f.String + "\n")
		}
	}
	return b.String(), logs.All()
}

func leaked(text string) []string {
	var out []string
	for _, s := range sentinels {
		if strings.Contains(text, s) {
			out = append(out, s)
		}
	}
	return out
}

func TestRouterLogsTemplatesNotIdentifiers(t *testing.T) {
	text, entries := exercise(t, NewGinWithZap)
	if l := leaked(text); len(l) > 0 {
		t.Fatalf("identifiers %v in the log:\n%s", l, text)
	}
	for _, want := range []string{
		"| 200 | GET     | /nudm-sdm/v2/{supi}/am-data |",
		"| 404 | PUT     | /nausf-auth/v1/ue-authentications/{authCtxId}/5g-aka-confirmation |",
		"| 204 | GET     | /namf-comm/v1/ue-contexts/{ueContextId}/{rest...} |",
		"| 404 | POST    | " + UnmatchedRoute + " |",
		"panic (string) in GET /panic/{ueIp}",
		"| 500 | GET     | /panic/{ueIp} |",
		"errors=1",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	// Method, status and a duration remain on every access line.
	access := regexp.MustCompile(`^\| \d{3} \| [A-Z]+ +\| \S+ \| [0-9.]+(µs|ms|s|ns) \| errors=\d+$`)
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Message, "| ") {
			n++
			if !access.MatchString(e.Message) {
				t.Errorf("access line %q", e.Message)
			}
		}
	}
	if n != 5 {
		t.Errorf("%d access lines, want 5", n)
	}
}

// TestOldUtilLoggerLeaks proves the test above detects the vulnerability: the util logger this
// file replaces writes the raw path and query.
func TestOldUtilLoggerLeaks(t *testing.T) {
	text, _ := exercise(t, utilLogger.NewGinWithZap)
	if len(leaked(text)) == 0 {
		t.Fatal("the util logger no longer leaks: re-check what this test is guarding")
	}
}

// unsafeGin are gin's own middlewares and constructors that log raw paths and queries or dump
// requests on a panic.
var unsafeGin = map[string]bool{
	"Logger": true, "LoggerWithConfig": true, "LoggerWithFormatter": true, "LoggerWithWriter": true,
	"Recovery": true, "RecoveryWithWriter": true, "CustomRecovery": true, "CustomRecoveryWithWriter": true,
	"Default": true,
}

// TestNoUtilGinLogger: no non-test file of the NF builds its router with the util logger or uses
// gin's own logging or recovery middleware.
func TestNoUtilGinLogger(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "vendor" || strings.HasPrefix(d.Name(), ".")) && path != ".." {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, parser.ImportsOnly|parser.ParseComments)
		if perr != nil {
			return perr
		}
		alias, ginAlias := "", ""
		for _, im := range f.Imports {
			p, uerr := strconv.Unquote(im.Path.Value)
			if uerr != nil {
				continue
			}
			name := ""
			if im.Name != nil {
				name = im.Name.Name
			}
			switch p {
			case "github.com/TOSSI-Foundation/Tossi-libs/util/logger":
				alias = "logger"
				if name != "" {
					alias = name
				}
			case "github.com/gin-gonic/gin":
				ginAlias = "gin"
				if name != "" {
					ginAlias = name
				}
			}
		}
		if alias == "" && ginAlias == "" {
			return nil
		}
		full, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			return perr
		}
		ast.Inspect(full, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			id, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			switch {
			case alias != "" && id.Name == alias && sel.Sel.Name == "NewGinWithZap":
				t.Errorf("%s: router built with util logger.NewGinWithZap (logs raw paths)", fset.Position(sel.Pos()))
			case ginAlias != "" && id.Name == ginAlias && unsafeGin[sel.Sel.Name]:
				t.Errorf("%s: gin.%s logs raw paths or dumps requests", fset.Position(sel.Pos()), sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestSBIDurationHistogram: every request is observed once with bounded labels (route template,
// normalised method, status class), errors and panics included, and no identifier.
func TestSBIDurationHistogram(t *testing.T) {
	exercise(t, NewGinWithZap)
	gin.SetMode(gin.TestMode)
	r := NewGinWithZap(zap.NewNop().Sugar())
	r.Handle("PROPFIND", "/odd/:x", func(c *gin.Context) { c.Status(http.StatusMultiStatus) })
	cctx, cancel := context.WithCancel(context.Background())
	r.GET("/slow/:supi", func(c *gin.Context) { cancel(); c.Status(http.StatusOK) })
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(context.Background(), "PROPFIND", "/odd/"+sentSupi, nil))
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(cctx, http.MethodGet, "/slow/"+sentSupi, nil))

	fams, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	series := map[string]uint64{}
	for _, f := range fams {
		if f.GetName() != "sbi_server_request_duration_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if len(l) != 3 {
				t.Errorf("labels %v", l)
			}
			key := l["method"] + " " + l["route"] + " " + l["status_class"]
			series[key] += m.GetHistogram().GetSampleCount()
		}
	}
	text := ""
	for k := range series {
		text += k + "\n"
	}
	if l := leaked(text); len(l) > 0 {
		t.Fatalf("identifiers %v in histogram labels:\n%s", l, text)
	}
	for _, want := range []string{
		"GET /nudm-sdm/v2/{supi}/am-data 2xx",
		"PUT /nausf-auth/v1/ue-authentications/{authCtxId}/5g-aka-confirmation 4xx",
		"GET /panic/{ueIp} 5xx",
		"POST " + UnmatchedRoute + " 4xx",
		"OTHER /odd/{x} 2xx",
		"GET /slow/{supi} cancelled",
	} {
		if series[want] == 0 {
			t.Errorf("no observation for %q in:\n%s", want, text)
		}
	}
}
