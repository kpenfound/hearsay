package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/reconfigure"
)

func runReconfigure(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs, cfg, configPath := newFlagSet("reconfigure", stderr)
	if err := controlFlags(fs, cfg, true); err != nil {
		return err
	}
	resolveDatabase := databaseFlag(fs, cfg)
	previousPath := fs.String("previous-config", "", "the configuration the retained storage is bound to")
	var sources []string
	fs.Func("source", "a source the restarted connectors process hosts; repeat as its own --source is, or omit for every configured source", func(id string) error {
		sources = append(sources, id)
		return nil
	})
	stopped := fs.Bool("services-stopped", false, "confirm that connectors, distiller, assert-worker, api and all are stopped everywhere")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resolveDatabase()
	if fs.NArg() != 0 {
		return errors.New("reconfigure takes no positional arguments")
	}
	if *previousPath == "" || *configPath == "" {
		return errors.New("reconfigure needs --previous-config and --config")
	}
	if !*stopped {
		return errors.New("stop every Hearsay service, then confirm with --services-stopped")
	}
	if cfg.Control.Mode != "owner" {
		return errors.New("reconfigure runs against the owner's storage, with control mode owner")
	}
	if err := cfg.Control.Validate(); err != nil {
		return err
	}
	if cfg.Database.URL == "" {
		return db.ErrNoDatabaseURL
	}
	ctx, err := withLogger(ctx, "", cfg, stderr)
	if err != nil {
		return err
	}
	previous, err := config.Load(*previousPath)
	if err != nil {
		return fmt.Errorf("loading the previous configuration: %w", err)
	}
	if err := loadConfig(ctx, cfg, *configPath); err != nil {
		return err
	}
	pool, err := db.Connect(ctx, cfg.Database.URL)
	if err != nil {
		return err
	}
	defer pool.Close()
	c := cfg.Control
	result, err := reconfigure.Apply(ctx, reconfigure.Request{Previous: previous, Next: cfg.Repo, Sources: sources, Barrier: db.CommitBarrier(pool),
		Storage: inbox.Options{Directory: c.Directory, Deployment: c.Deployment, MaxBytes: c.MaxBytes,
			MaxPending: c.MaxPending, MaxPayload: c.MaxPayload, OutcomeRetention: c.OutcomeRetention}})
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(result)
}
