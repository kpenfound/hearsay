package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestPrivateControlRoleCannotBeBypassed(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		env  string
		want string
	}{
		{"empty role flag", []string{"connectors", "--control-mode", ""}, "", "control mode must be owner or client"},
		{"unknown role", []string{"connectors", "--control-mode", "replica"}, "", "control mode must be owner or client"},
		{"worker owner", []string{"distiller", "--control-mode", "owner"}, "", "only connectors"},
		{"API owner", []string{"api", "--control-mode", "owner"}, "", "only connectors"},
		{"assertion owner", []string{"assert-worker", "--control-mode", "owner"}, "", "only connectors"},
		{"empty environment role", []string{"connectors"}, "empty", "control mode must be owner or client"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv("HEARSAY_CONTROL_MODE", "")
			}
			var stdout, stderr bytes.Buffer
			err := run(t.Context(), tc.args, &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("role refusal = %v, want %q", err, tc.want)
			}
		})
	}
}
