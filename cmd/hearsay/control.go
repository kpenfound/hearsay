package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/kpenfound/hearsay/internal/config"
)

func controlFlags(fs *flag.FlagSet, cfg *config.Config, owner bool) error {
	c := &cfg.Control
	*c = config.DefaultControl()
	c.Mode = "client"
	if owner {
		c.Mode = "owner"
	}
	fs.Func("control-mode", "private durable boundary role: owner or client; only connectors owns storage", func(mode string) error {
		if mode != "owner" && mode != "client" {
			return errors.New("control mode must be owner or client")
		}
		if mode == "owner" && !owner {
			return errors.New("only connectors may own durable control storage")
		}
		c.Mode = mode
		return nil
	})
	fs.StringVar(&c.Directory, "data-dir", "", "existing absolute directory on retained writable storage; owner only")
	fs.BoolVar(&c.Retained, "data-retained", false, "acknowledge that the owner's data directory is retained across container replacement")
	fs.StringVar(&c.Listen, "control-listen", c.Listen, "separate private owner listener; never the public webhook or API address")
	fs.StringVar(&c.URL, "control-url", c.URL, "private durable owner's URL")
	fs.StringVar(&c.Deployment, "deployment", "", "stable deployment identity shared by private peers")
	fs.StringVar(&c.TokenEnv, "control-token-env", c.TokenEnv, "environment variable containing the private service credential")
	fs.Int64Var(&c.MaxBytes, "inbox-max-bytes", c.MaxBytes, "maximum retained logical inbox bytes, including checkpoints and identity tombstones")
	fs.IntVar(&c.MaxPending, "inbox-max-pending", c.MaxPending, "maximum unresolved accepted records")
	fs.IntVar(&c.MaxPayload, "inbox-max-payload", c.MaxPayload, "maximum acceptance or local state payload bytes")
	fs.DurationVar(&c.OutcomeRetention, "inbox-outcome-retention", c.OutcomeRetention, "minimum retention after a resolved outcome")
	for flagName, envName := range map[string]string{
		"control-mode": "HEARSAY_CONTROL_MODE", "data-dir": "HEARSAY_DATA_DIR", "data-retained": "HEARSAY_DATA_RETAINED",
		"control-listen": "HEARSAY_CONTROL_LISTEN", "control-url": "HEARSAY_CONTROL_URL", "deployment": "HEARSAY_DEPLOYMENT",
		"control-token-env": "HEARSAY_CONTROL_TOKEN_ENV", "inbox-max-bytes": "HEARSAY_INBOX_MAX_BYTES",
		"inbox-max-pending": "HEARSAY_INBOX_MAX_PENDING", "inbox-max-payload": "HEARSAY_INBOX_MAX_PAYLOAD",
		"inbox-outcome-retention": "HEARSAY_INBOX_OUTCOME_RETENTION",
	} {
		if value, ok := os.LookupEnv(envName); ok {
			if err := fs.Set(flagName, value); err != nil {
				return fmt.Errorf("reading %s: %w", envName, err)
			}
		}
	}
	return nil
}
