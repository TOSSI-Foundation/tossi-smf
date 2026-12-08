// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// TestLibraryLoggersWrapped: every shared-library logger this NF links goes through the
// redacting core, and the wrapping redacts (synthetic sentinels).
func TestLibraryLoggersWrapped(t *testing.T) {
	for name, l := range LibraryLoggers() {
		if l == nil {
			t.Errorf("%s is nil", name)
			continue
		}
		if _, ok := l.Desugar().Core().(*redactingCore); !ok {
			t.Errorf("%s core is %T, not the redacting core", name, l.Desugar().Core())
		}
	}
	core, logs := observer.New(zapcore.DebugLevel)
	w := wrapLibrary(zap.New(core).Sugar().With("component", "LIB"))
	w.Errorf("GET http://udm/nudm-sdm/v2/imsi-001019999999981/am-data from 198.51.100.81: %v", "refused")
	e := logs.All()[0]
	if strings.Contains(e.Message, "9999999981") || strings.Contains(e.Message, "198.51.100.81") || !strings.Contains(e.Message, "refused") {
		t.Errorf("library message %q", e.Message)
	}
	if len(e.Context) != 1 || e.Context[0].String != "LIB" {
		t.Errorf("library fields lost: %v", e.Context)
	}
}

// TestNoOpenapiDebugDumps: no NF code enables the openapi clients' Debug mode, which dumps whole
// requests and responses (bodies with subscriber data) at Info.
func TestNoOpenapiDebugDumps(t *testing.T) {
	re := regexp.MustCompile(`\.Debug\s*=\s*true|\bDebug:\s*true`)
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != ".." && (d.Name() == "vendor" || strings.HasPrefix(d.Name(), ".")) {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		if loc := re.FindIndex(b); loc != nil {
			t.Errorf("%s: %q enables request/response dumps", path, b[loc[0]:loc[1]])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
