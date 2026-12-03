//go:build integration

package slack_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/connector/slack"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
)

type resyncInterruption struct {
	inbox.Backend
	source string
	fired  bool
}

func (b *resyncInterruption) RecordOutcome(ctx context.Context, req inbox.OutcomeRequest) error {
	if !b.fired && req.Outcome.Status == inbox.Committed {
		b.fired = true
		if err := (connector.LocalResyncs{Backend: b.Backend}).Owe(ctx, b.source, public); err != nil {
			return err
		}
		return errors.New("interrupted after commit with a concurrent resync request")
	}
	return b.Backend.RecordOutcome(ctx, req)
}

func TestSlackRuntimeResyncRetainsConcurrentDebtAfterCommitAndRestart(t *testing.T) {
	pool := dbtest.Pool(t)
	fake := newFakeSlack(t, func(int, *websocket.Conn) {})
	src := fake.resolved()
	src.ID = dbtest.UniqueID()
	src.Containers = []string{public}
	fake.channels[public] = `{"id":"C0PUBLIC","is_channel":true,"is_private":true,"is_member":true}`
	root := publicRoot()
	root.Source, root.ID = src.ID, connector.EventID(src.ID, root.NativeID)
	root.Payload.Author.Source = src.ID
	if err := l0.New(pool).Emit(t.Context(), root); err != nil {
		t.Fatal(err)
	}
	opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 4 << 20, MaxPending: 20, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
	open := func() *inbox.Store {
		t.Helper()
		s, err := inbox.Open(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	store := open()
	defer func() { _ = store.Close() }()
	resyncs := connector.LocalResyncs{Backend: store}
	if err := resyncs.Owe(t.Context(), src.ID, public); err != nil {
		t.Fatal(err)
	}
	build := func(backend inbox.Backend) *connector.Runtime {
		t.Helper()
		reg := connector.NewRegistry()
		if err := reg.Register(slack.Type, slack.Factory); err != nil {
			t.Fatal(err)
		}
		rt, err := connector.NewRuntime(t.Context(), connector.RuntimeOptions{Sources: []connector.SourceConfig{src}, Registry: reg, Sink: l0.New(pool),
			Acceptance: ingress.Factory(backend, nil), Windowed: true, Cursors: connector.LocalCursors{Backend: backend}, Resyncs: connector.LocalResyncs{Backend: backend}, Exposure: l0.New(pool),
			Lookup: func(v string) (string, bool) { return v, true }})
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}
	fault := &resyncInterruption{Backend: store, source: src.ID}
	rt := build(fault)
	writer := &ingress.PostgresWriter{Pool: pool}
	if err := rt.RunSources(t.Context(), ingress.AdmittedFactory(fault, nil, writer, nil, 0)); err == nil {
		t.Fatal("resync completed despite failed local acknowledgement")
	}
	all, err := resyncs.Resyncs(t.Context(), src.ID)
	if err != nil || len(all) != 1 || !all[0].Owed || all[0].Generation != 2 || all[0].Cursor != "" {
		t.Fatalf("concurrent debt = %+v, %v", all, err)
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	rt = build(store)
	defer func() { _ = rt.Close(t.Context()) }()
	cutoff, err := store.CaptureCutoff(t.Context(), "recovery")
	if err != nil {
		t.Fatal(err)
	}
	d := &ingress.Drainer{Backend: store, Writer: writer}
	result, err := d.DrainThrough(t.Context(), cutoff, 0)
	if err != nil || !result.Complete() {
		t.Fatalf("resync receipt recovery = %+v, %v", result, err)
	}
	if err := rt.RunSources(t.Context(), ingress.AdmittedFactory(store, nil, writer, nil, 0)); err != nil {
		t.Fatal(err)
	}
	all, err = (connector.LocalResyncs{Backend: store}).Resyncs(t.Context(), src.ID)
	if err != nil || len(all) != 1 || all[0].Owed || all[0].Generation != 2 {
		t.Fatalf("completed current debt = %+v, %v", all, err)
	}
	current, err := l0.New(pool).CurrentArtifacts(t.Context(), src.ID)
	if err != nil || len(current) != 1 || current[0].ACL[0].Kind != connector.ACLGroup {
		t.Fatalf("resynced source ACL = %+v, %v", current, err)
	}
}
