package service

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// OpenControl builds a private client or the connectors-owned durable host.
// An empty mode supports callers injecting all dependencies directly.
func OpenControl(ctx context.Context, cfg *config.Config, canOwn bool) (inbox.Backend, *control.Host, error) {
	c := cfg.Control
	if err := c.Validate(); err != nil {
		return nil, nil, err
	}
	if c.Mode == "" {
		return nil, nil, nil
	}
	if c.Mode == "owner" && !canOwn {
		return nil, nil, errors.New("only connectors may own durable control storage")
	}
	token := os.Getenv(c.TokenEnv)
	if len(token) < 32 {
		return nil, nil, fmt.Errorf("private control credential environment %q must contain at least 32 bytes", c.TokenEnv)
	}
	digest, err := cfg.Repo.SecurityDigest()
	if err != nil {
		return nil, nil, err
	}
	if c.Mode == "client" {
		client, err := control.NewClient(c.URL, token, control.Identity{Deployment: c.Deployment, ConfigDigest: digest})
		return client, nil, err
	}
	host, err := control.OpenHost(ctx, inbox.Options{Directory: c.Directory, Deployment: c.Deployment, ConfigDigest: digest,
		MaxBytes: c.MaxBytes, MaxPending: c.MaxPending, MaxPayload: c.MaxPayload, OutcomeRetention: c.OutcomeRetention}, c.Listen, token)
	if err != nil {
		return nil, nil, err
	}
	return host.Store, host, nil
}
