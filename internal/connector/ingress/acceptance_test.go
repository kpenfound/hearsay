package ingress_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func localOptions(t *testing.T) inbox.Options {
	t.Helper()
	return inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 8 << 20, MaxPending: 512, MaxPayload: 1 << 16, OutcomeRetention: time.Hour}
}

func openInbox(t *testing.T, opts inbox.Options) *inbox.Store {
	t.Helper()
	store, err := inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func event(source, id string) connector.Event {
	return connector.Event{Source: source, NativeID: id, Kind: connector.KindMessage,
		Time:    time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC),
		Payload: connector.Payload{Artifact: id, Container: connector.Container{Kind: connector.ContainerChannel, NativeID: "room"}, Text: "message", Author: &connector.Identity{Source: source, Kind: connector.IdentityUser, NativeID: "author"}},
		ACL:     connector.ACL{{Kind: connector.ACLPublic}}}
}

func eventQueue(store inbox.Backend, source string) *ingress.Adapter {
	return ingress.Events(store, connector.SourceConfig{ID: source, Containers: []string{"room"}},
		connector.Descriptor{Kinds: []connector.Kind{connector.KindMessage, connector.KindTombstone}},
		func(caller string) error {
			if caller != "agent" {
				return errors.New("caller is not authorized")
			}
			return nil
		})
}

func accept(t *testing.T, queue *ingress.Adapter, id string, ev connector.Event) inbox.Receipt {
	t.Helper()
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := queue.Accept(t.Context(), "agent", id, raw)
	if err != nil {
		t.Fatal(err)
	}
	return receipt
}

func TestAcceptanceValidatesBeforeDurableCommit(t *testing.T) {
	for _, tt := range []struct {
		name   string
		caller string
		change func(*connector.Event)
	}{
		{"unauthorized", "stranger", func(*connector.Event) {}},
		{"foreign source", "agent", func(ev *connector.Event) { ev.Source = "other" }},
		{"undeclared kind", "agent", func(ev *connector.Event) { ev.Kind = connector.KindIssue }},
		{"container denied", "agent", func(ev *connector.Event) { ev.Payload.Container.NativeID = "private" }},
		{"invalid event", "agent", func(ev *connector.Event) { ev.Time = time.Time{} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := openInbox(t, localOptions(t))
			q := eventQueue(store, "source")
			ev := event("source", "one")
			tt.change(&ev)
			raw, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := q.Accept(t.Context(), tt.caller, "one", raw); err == nil {
				t.Fatal("Accept() succeeded for refused input")
			}
			stats, err := store.Stats(t.Context())
			if err != nil || stats.Sequence != 0 || stats.Pending != 0 {
				t.Fatalf("Stats() = %+v, %v; want no durable acceptance", stats, err)
			}
		})
	}
}

func TestReceiptIdentityIsolationAndRetainedRestart(t *testing.T) {
	opts := localOptions(t)
	store, err := inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	q := eventQueue(store, "source")
	ev := event("source", "one")
	first := accept(t, q, "request", ev)
	if again := accept(t, q, "request", ev); again != first {
		t.Fatalf("retry = %+v; want %+v", again, first)
	}
	for _, tt := range []struct{ name, source, caller string }{
		{"another caller", "source", "other"},
		{"another source", "other", "agent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			other := eventQueue(store, tt.source)
			if _, err := other.Lookup(t.Context(), tt.caller, first.ID); !errors.Is(err, inbox.ErrNotFound) {
				t.Fatalf("foreign lookup = %v; want not found", err)
			}
		})
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openInbox(t, opts)
	q = eventQueue(reopened, "source")
	record, err := q.Lookup(t.Context(), "agent", first.ID)
	if err != nil || record.Outcome.Status != inbox.Pending || record.Receipt != first {
		t.Fatalf("retained receipt = %+v, %v", record, err)
	}
}

type failingWriter struct{}

func (failingWriter) Commit(context.Context, inbox.Record) (inbox.Outcome, error) {
	return inbox.Outcome{}, errors.New("unknown write result")
}

type brokenPage struct{ inbox.Backend }

func (brokenPage) PendingThrough(context.Context, uint64, uint64, int) ([]inbox.Record, error) {
	return nil, errors.New("storage unavailable")
}

func TestFailureKeepsCutoffBarrierClosed(t *testing.T) {
	for _, name := range []string{"unknown writer error", "local read failure", "unverified result"} {
		t.Run(name, func(t *testing.T) {
			if name == "unverified result" {
				if (ingress.DrainResult{}).Complete() {
					t.Fatal("unverified result opened the barrier")
				}
				return
			}
			store := openInbox(t, localOptions(t))
			q := eventQueue(store, "source")
			first := accept(t, q, "one", event("source", "one"))
			accept(t, q, "two", event("source", "two"))
			backend := inbox.Backend(store)
			if name == "local read failure" {
				backend = brokenPage{store}
			}
			drainer := ingress.Drainer{Backend: backend, Writer: failingWriter{}}
			result, err := drainer.DrainThrough(t.Context(), first.Sequence+1, 0)
			if err == nil || result.Complete() {
				t.Fatalf("DrainThrough() = %+v, %v; want closed barrier", result, err)
			}
			if name == "unknown writer error" {
				if result.Unresolved != 2 {
					t.Fatalf("unresolved = %d; want 2", result.Unresolved)
				}
				record, err := q.Lookup(t.Context(), "agent", first.ID)
				if err != nil || record.Outcome.Status != inbox.Retryable {
					t.Fatalf("receipt = %+v, %v; want retryable", record, err)
				}
			}
		})
	}
}

func TestSecurityGuardsRefuseAcceptanceAndReplay(t *testing.T) {
	for _, name := range []string{"acceptance fence", "replay fence"} {
		t.Run(name, func(t *testing.T) {
			store := openInbox(t, localOptions(t))
			q := eventQueue(store, "source")
			if name == "acceptance fence" {
				q.Guard = func(context.Context, ingress.Envelope, func(context.Context) (inbox.Receipt, error)) (inbox.Receipt, error) {
					return inbox.Receipt{}, inbox.ErrFenced
				}
				raw, err := json.Marshal(event("source", "one"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := q.Accept(t.Context(), "agent", "one", raw); !errors.Is(err, inbox.ErrFenced) {
					t.Fatalf("Accept(fenced) = %v", err)
				}
				stats, err := store.Stats(t.Context())
				if err != nil || stats.Pending != 0 {
					t.Fatalf("fenced acceptance = %+v, %v", stats, err)
				}
				return
			}
			receipt := accept(t, q, "one", event("source", "one"))
			drainer := ingress.Drainer{Backend: store, Writer: failingWriter{}, Guard: func(context.Context, inbox.Record, func(context.Context) error) error { return inbox.ErrFenced }}
			result, err := drainer.DrainThrough(t.Context(), receipt.Sequence, 0)
			if !errors.Is(err, inbox.ErrFenced) || result.Complete() || result.Unresolved != 1 {
				t.Fatalf("fenced replay = %+v, %v", result, err)
			}
		})
	}
}
