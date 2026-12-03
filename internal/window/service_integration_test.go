//go:build integration

package window_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/obsidian"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/service/connectors"
	"github.com/kpenfound/hearsay/internal/window"
)

func TestConnectorsCoordinatorRequiresSourceCommitAndDefersLaterArrivals(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "scheduled retry"
		if restart {
			name = "retained storage restart"
		}
		t.Run(name, func(t *testing.T) { sourceWindow(t, restart) })
	}
}

func sourceWindow(t *testing.T, restart bool) {
	t.Helper()
	database := dbtest.Scratch(t, "window_sources")
	activity := &dbtest.Activity{}
	poolConfig := database.Config()
	activity.Instrument(poolConfig)
	pool, err := pgxpool.NewWithConfig(t.Context(), poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	source := dbtest.UniqueID()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "Notes"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "Notes", "a.md"), []byte("collected only during admission"), 0644); err != nil {
		t.Fatal(err)
	}
	settings, err := json.Marshal(obsidian.Settings{Root: root, Owner: connector.Identity{Source: "people", Kind: connector.IdentityUser, NativeID: "owner"}})
	if err != nil {
		t.Fatal(err)
	}
	src := connector.SourceConfig{ID: source, Type: obsidian.Type, Containers: []string{"Notes"}, Settings: settings}
	registry := connector.NewRegistry()
	if err := registry.Register(obsidian.Type, obsidian.Factory); err != nil {
		t.Fatal(err)
	}
	queuedSource := connector.SourceConfig{ID: source + "-queued", Type: connector.FakeType, Containers: []string{"Notes"}}
	if err := registry.Register(connector.FakeType, connector.FakeFactory); err != nil {
		t.Fatal(err)
	}
	token := "01234567890123456789012345678901"
	options := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test",
		MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
	host, err := control.OpenHost(t.Context(), options, "127.0.0.1:0", token)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = host.Close() }()
	address := host.Address().String()
	client, err := control.NewClient("http://"+host.Address().String(), token, control.Identity{Deployment: "test", ConfigDigest: "test"})
	if err != nil {
		t.Fatal(err)
	}
	acceptance := ingress.Events(host.Store, queuedSource, connector.Descriptor{Kinds: []connector.Kind{connector.KindIssue}}, func(string) error { return nil })
	post := func(id string) inbox.Receipt {
		t.Helper()
		ev := connector.Event{Source: queuedSource.ID, NativeID: id, Kind: connector.KindIssue, Time: time.Now(),
			Payload: connector.Payload{Artifact: id, Text: "captured source content", Author: &connector.Identity{Source: "people", Kind: connector.IdentityUser, NativeID: "owner"}, Container: connector.Container{Kind: connector.ContainerFolder, NativeID: "Notes"}},
			ACL:     connector.ACL{{Kind: connector.ACLPublic}}}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := acceptance.Accept(t.Context(), "owner", id, raw)
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	first := post("captured")
	c := newClock()
	captured := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var refuseSource atomic.Bool
	refuseSource.Store(true)
	guard := func(ctx context.Context, record inbox.Record, commit func(context.Context) error) error {
		if record.Receipt.ID == first.ID {
			once.Do(func() { close(captured) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		} else if refuseSource.Load() {
			return errors.New("source commit unavailable")
		}
		return commit(ctx)
	}
	cfg := &config.Config{Control: config.Control{Mode: "owner"}, Repo: config.Repo{Sources: []connector.SourceConfig{src, queuedSource}}}
	startConnectors := func() func() {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return launch(t, func(ctx context.Context) error {
			return connectors.Run(ctx, cfg, connectors.Deps{Control: host.Store, ControlHost: host, Pool: pool,
				Registry: registry, Listener: listener, WindowClock: c, ReplayGuard: guard})
		})
	}
	stopConnectors := startConnectors()
	var distills atomic.Int32
	handle := func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
		if a.Stage == control.Distill {
			distills.Add(1)
			documents, err := l0.New(database).Documents(ctx, source)
			if err != nil || len(documents) != 1 {
				return control.StageResult{}, errors.New("source emission not committed before distillation")
			}
			if a.Cutoff != first.Sequence {
				return control.StageResult{}, errors.New("source work expanded captured cutoff")
			}
		}
		return control.StageResult{Complete: true}, nil
	}
	stopPeers := peers(t, client, handle)
	c.set(schedule(t, c))
	select {
	case <-captured:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator did not admit captured ingress")
	}
	later := post("later")
	close(release)
	blocked := waitProgress(t, client, func(p window.Progress) bool { return p.State == "blocked" })
	if blocked.Window.Stage != control.Sources || blocked.Window.Cutoff != first.Sequence || distills.Load() != 0 {
		t.Fatalf("source failure opened barrier: %+v, distills=%d", blocked, distills.Load())
	}
	before := activity.Total()
	for range 3 {
		if _, err := window.ReadStatus(t.Context(), client, c.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if activity.Total() != before {
		t.Fatal("blocked status queried Postgres")
	}
	if restart {
		stopPeers()
		stopConnectors()
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
		host, err = control.OpenHost(t.Context(), options, address, token)
		if err != nil {
			t.Fatal(err)
		}
		acceptance = ingress.Events(host.Store, queuedSource, connector.Descriptor{Kinds: []connector.Kind{connector.KindIssue}}, func(string) error { return nil })
		stopConnectors = startConnectors()
		stopPeers = peers(t, client, handle)
	}
	refuseSource.Store(false)
	c.set(blocked.RetryAt)
	finished := waitProgress(t, client, func(p window.Progress) bool { return p.State == "complete" })
	if finished.Window.ID != blocked.Window.ID || (restart && finished.Window.Fence <= blocked.Window.Fence) || distills.Load() != 1 {
		t.Fatalf("source recovery = %+v; distills=%d", finished, distills.Load())
	}
	pending, err := acceptance.Lookup(t.Context(), "owner", later.ID)
	if err != nil || pending.Outcome.Status != inbox.Pending {
		t.Fatalf("later arrival = %+v, %v", pending, err)
	}
	if activity.Queries.Load() == 0 {
		t.Fatal("admitted source/replay did not use Postgres")
	}
	before = activity.Total()
	_ = post("quiet")
	for range 5 {
		if _, err := window.ReadStatus(t.Context(), client, c.Now()); err != nil {
			t.Fatal(err)
		}
	}
	timer := time.NewTimer(1200 * time.Millisecond)
	defer timer.Stop()
	<-timer.C
	if activity.Total() != before {
		t.Fatalf("idle coordinator/source made %d Postgres operations", activity.Total()-before)
	}
	stopPeers()
	stopConnectors()
}
