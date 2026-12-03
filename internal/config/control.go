package config

import (
	"errors"
	"path/filepath"
	"time"
)

// Control configures the private durable owner or a client, separately from public service listeners.
type Control struct {
	Mode             string
	Directory        string
	Retained         bool
	Listen           string
	URL              string
	Deployment       string
	TokenEnv         string
	MaxBytes         int64
	MaxPending       int
	MaxPayload       int
	OutcomeRetention time.Duration
}

// DefaultControl provides bounded process defaults; retained storage and identity are explicit.
func DefaultControl() Control {
	return Control{Listen: "127.0.0.1:8084", URL: "http://127.0.0.1:8084",
		TokenEnv: "HEARSAY_CONTROL_TOKEN", MaxBytes: 1 << 30, MaxPending: 100000, MaxPayload: 1 << 20,
		OutcomeRetention: 7 * 24 * time.Hour}
}

// Validate refuses unsafe writer and private transport configurations before opening state.
func (c Control) Validate() error {
	if c.Mode == "" {
		return nil
	}
	if c.Mode != "owner" && c.Mode != "client" {
		return errors.New("control mode must be owner or client")
	}
	if c.Deployment == "" || c.TokenEnv == "" {
		return errors.New("private control requires deployment identity and credential environment reference")
	}
	if c.Mode == "client" {
		if c.Directory != "" {
			return errors.New("control clients must not mount or open the owner's data directory")
		}
		if c.URL == "" {
			return errors.New("control client requires the owner's private URL")
		}
		return nil
	}
	if !c.Retained || !filepath.IsAbs(c.Directory) {
		return errors.New("control owner requires an absolute data directory and explicit retained storage acknowledgement")
	}
	if c.Listen == "" || c.MaxBytes < 4096 || c.MaxPending < 1 || c.MaxPayload < 1 || c.MaxPayload > 4<<20 || c.OutcomeRetention <= 0 {
		return errors.New("control owner requires a private listener and positive bounded capacity and retention")
	}
	return nil
}
