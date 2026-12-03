//go:build integration

package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/internal/db/dbtest"
)

func TestExplicitDatabaseDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name string
		url  func(*testing.T) string
		want string
	}{
		{"compatible", func(t *testing.T) string { return dbtest.URL(t) }, ""},
		{"unreachable", func(*testing.T) string { return "postgres://hearsay@127.0.0.1:1/hearsay?connect_timeout=1" }, "connecting to postgres"},
		{"unmigrated", func(t *testing.T) string { return dbtest.Create(t, "diagnostic") }, "migrate up"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(t.Context(), []string{"diagnose", "database", "--database-url", tc.url(t)}, &stdout, &stderr)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("diagnostic = %v, want %s", err, tc.want)
				}
			} else if err != nil || !strings.Contains(stdout.String(), `"status":"ok"`) || !strings.Contains(stdout.String(), `"diagnostic"`) {
				t.Fatalf("diagnostic = %s, %v", &stdout, err)
			}
		})
	}
}
