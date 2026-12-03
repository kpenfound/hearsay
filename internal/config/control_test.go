package config_test

import (
	"testing"

	"github.com/kpenfound/hearsay/internal/config"
)

func TestControlRefusesUnsafeConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*config.Control)
	}{
		{"unknown role", func(c *config.Control) { c.Mode = "replica" }},
		{"missing deployment", func(c *config.Control) { c.Deployment = "" }},
		{"missing credential reference", func(c *config.Control) { c.TokenEnv = "" }},
		{"ephemeral directory", func(c *config.Control) { c.Retained = false }},
		{"relative directory", func(c *config.Control) { c.Directory = "data" }},
		{"missing private listener", func(c *config.Control) { c.Listen = "" }},
		{"unbounded bytes", func(c *config.Control) { c.MaxBytes = 0 }},
		{"unbounded pending", func(c *config.Control) { c.MaxPending = 0 }},
		{"unbounded payload", func(c *config.Control) { c.MaxPayload = 0 }},
		{"oversized payload", func(c *config.Control) { c.MaxPayload = 5 << 20 }},
		{"unbounded outcomes", func(c *config.Control) { c.OutcomeRetention = 0 }},
		{"client mounts storage", func(c *config.Control) { c.Mode = "client" }},
		{"client without endpoint", func(c *config.Control) { c.Mode = "client"; c.Directory = ""; c.URL = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config.DefaultControl()
			c.Mode, c.Deployment, c.Directory, c.Retained = "owner", "test", t.TempDir(), true
			if err := c.Validate(); err != nil {
				t.Fatal(err)
			}
			tc.edit(&c)
			if err := c.Validate(); err == nil {
				t.Fatal("unsafe control configuration accepted")
			}
		})
	}
}
