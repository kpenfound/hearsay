package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/kpenfound/hearsay/internal/db"
)

func runDiagnose(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs, cfg, _ := newFlagSet("diagnose", stderr)
	resolveDatabase := databaseFlag(fs, cfg)
	timeout := fs.Duration("timeout", 10*time.Second, "maximum time for the intentional database diagnostic")
	action, rest, err := parseAction(fs, args, "")
	if err != nil {
		return err
	}
	if action != "database" {
		return fmt.Errorf("unknown diagnostic %q: want database", action)
	}
	if err := checkArgs(fs, action, rest, "database-url", "timeout"); err != nil {
		return err
	}
	if *timeout <= 0 {
		return fmt.Errorf("diagnostic timeout must be positive")
	}
	resolveDatabase()
	ctx, cancel := context.WithTimeout(db.WithWake(ctx, db.Diagnostic), *timeout)
	defer cancel()
	pool, err := db.Open(ctx, cfg.Database.URL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := db.CheckSchema(ctx, pool); err != nil {
		return err
	}
	err = json.NewEncoder(stdout).Encode(struct {
		Status   string              `json:"status"`
		Database db.ActivitySnapshot `json:"database"`
	}{"ok", db.PoolActivity(pool).Snapshot()})
	if err != nil {
		return fmt.Errorf("writing database diagnostic: %w", err)
	}
	return nil
}
