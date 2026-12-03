package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/window"
)

func runWindowStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs, cfg, configPath := newFlagSet("window-status", stderr)
	if err := controlFlags(fs, cfg, false); err != nil {
		return err
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("window-status takes no positional arguments")
	}
	if err := loadConfig(ctx, cfg, *configPath); err != nil {
		return err
	}
	backend, _, err := service.OpenControl(ctx, cfg, false)
	if err != nil {
		return err
	}
	status, err := window.ReadStatus(ctx, backend, time.Now())
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(status)
}
