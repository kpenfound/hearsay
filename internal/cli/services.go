package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/api"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/distill"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/tailnet"
	"github.com/kpenfound/hearsay/internal/telemetry"
	"github.com/kpenfound/hearsay/internal/version"
)

func configFlag(in Invocation, fs *flag.FlagSet) *string {
	return fs.String("config", in.env("HEARSAY_CONFIG", ""), "path to config.toml")
}

func loadConfig(path string) (config.Config, error) {
	if path == "" {
		return config.Config{}, errors.New("no configuration: pass --config or set HEARSAY_CONFIG")
	}
	return config.Load(path)
}

type service struct {
	cfg   config.Config
	pool  *pgxpool.Pool
	spans telemetry.Sink
	stop  func()
}

func startService(ctx context.Context, in Invocation, name string, args []string) (context.Context, *service, error) {
	fs := newFlags(in, name)
	path := configFlag(in, fs)
	if positional, err := parse(fs, args); err != nil {
		return ctx, nil, err
	} else if len(positional) > 0 {
		return ctx, nil, fmt.Errorf("unexpected argument %q", positional[0])
	}
	log, err := telemetry.NewLogger(in.env("HEARSAY_LOG_LEVEL", "info"), in.env("HEARSAY_LOG_FORMAT", "auto"), in.Stderr)
	if err != nil {
		return ctx, nil, err
	}
	ctx = telemetry.WithLogger(ctx, log.With("service", name, "version", version.Info().Version))
	cfg, err := loadConfig(*path)
	if err != nil {
		return ctx, nil, err
	}
	url, _ := in.Getenv(cfg.Database.URLEnv)
	pool, err := db.Connect(ctx, url)
	if err != nil {
		return ctx, nil, err
	}
	svc := &service{cfg: cfg, pool: pool, spans: telemetry.Discard}
	var wg sync.WaitGroup
	exportCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if cfg.Telemetry.Endpoint != "" {
		exporter := telemetry.NewExporter(cfg.Telemetry.Endpoint, 2*time.Second)
		svc.spans = exporter
		wg.Add(1)
		go func() {
			defer wg.Done()
			exporter.Run(exportCtx)
		}()
	}
	svc.stop = func() {
		cancel()
		wg.Wait()
		pool.Close()
	}
	return ctx, svc, nil
}

func runAPI(ctx context.Context, in Invocation, args []string) error {
	ctx, svc, err := startService(ctx, in, "api", args)
	if err != nil {
		return err
	}
	defer svc.stop()
	tokens, err := svc.cfg.Tokens(in.Getenv)
	if err != nil {
		return err
	}
	deps := api.Deps{Store: store.New(svc.pool), Tokens: tokens, Spans: svc.spans, Ready: svc.pool.Ping}
	if name := svc.cfg.Listen.Tailnet; name != "" {
		deps.Tailnet = tailnet.New(tailnet.Config{Hostname: name, Dir: svc.cfg.Listen.TailnetDir, HTTP: svc.cfg.Listen.TailnetHTTP,
			Join: tailnet.JoinTailscale(telemetry.Logger(ctx))})
	}
	return api.Run(ctx, svc.cfg, deps)
}

func runDistiller(ctx context.Context, in Invocation, args []string) error {
	ctx, svc, err := startService(ctx, in, "distiller", args)
	if err != nil {
		return err
	}
	defer svc.stop()
	d := svc.cfg.Distill
	model := &llm.Client{URL: d.URL, Model: d.Model, Reasoning: d.Reasoning, HTTP: &http.Client{}}
	if d.APIKeyEnv != "" {
		key, ok := in.Getenv(d.APIKeyEnv)
		if !ok || key == "" {
			return fmt.Errorf("distill.api_key_env names %s, which is unset", d.APIKeyEnv)
		}
		model.APIKey = key
	}
	return distill.Run(ctx, svc.cfg, distill.Deps{Store: store.New(svc.pool), Model: model, Endpoint: model.Host(), Spans: svc.spans})
}

func runMigrate(ctx context.Context, in Invocation, args []string) error {
	fs := newFlags(in, "migrate")
	path := configFlag(in, fs)
	positional, err := parse(fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "one of: up, status"); err != nil {
		return err
	}
	envName := config.Default().Database.URLEnv
	if *path != "" {
		cfg, err := config.Load(*path)
		if err != nil {
			return err
		}
		envName = cfg.Database.URLEnv
	}
	url, _ := in.Getenv(envName)
	m, err := db.NewMigrator(ctx, url, nil)
	if err != nil {
		return err
	}
	defer func() { _ = m.Close() }()
	switch positional[0] {
	case "up":
		applied, err := m.Up(ctx)
		for _, a := range applied {
			fmt.Fprintf(in.Stdout, "applied %s in %s\n", a.Name, a.Duration.Round(time.Millisecond))
		}
		if err != nil {
			return err
		}
		if len(applied) == 0 {
			fmt.Fprintln(in.Stdout, "the schema is current")
		}
		return nil
	case "status":
		statuses, err := m.Status(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(in.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "VERSION\tMIGRATION\tAPPLIED")
		for _, s := range statuses {
			applied := "no"
			if s.Applied {
				applied = stamp(s.AppliedAt)
			}
			fmt.Fprintf(tw, "%d\t%s\t%s\n", s.Version, s.Name, applied)
		}
		return tw.Flush()
	}
	return fmt.Errorf("unknown migrate action %q: one of up, status", positional[0])
}

func runConfig(_ context.Context, in Invocation, args []string) error {
	if len(args) == 0 || args[0] != "validate" || len(args) > 2 {
		return errors.New("usage: hearsay config validate [path]")
	}
	path := in.env("HEARSAY_CONFIG", "")
	if len(args) == 2 {
		path = args[1]
	}
	cfg, err := loadConfig(path)
	if err != nil {
		return err
	}
	fmt.Fprintf(in.Stdout, "%s is valid: %d sources, %d agents\n", path, len(cfg.Sources), len(cfg.Agents))
	return nil
}

func runVersion(_ context.Context, in Invocation, _ []string) error {
	fmt.Fprintln(in.Stdout, version.Info().String())
	return nil
}
