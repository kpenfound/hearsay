package connector_test

import (
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestLocalResyncCompletionRetainsConcurrentRequestsAcrossRestart(t *testing.T) {
	for _, action := range []string{"save", "finish"} {
		t.Run(action, func(t *testing.T) {
			opts := inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 20, MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour}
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
			if err := resyncs.Owe(t.Context(), "source", "channel"); err != nil {
				t.Fatal(err)
			}
			all, err := resyncs.Resyncs(t.Context(), "source")
			if err != nil || len(all) != 1 {
				t.Fatalf("initial obligation = %+v, %v", all, err)
			}
			first := all[0]
			if err := resyncs.Owe(t.Context(), "source", "channel"); err != nil {
				t.Fatal(err)
			}
			if action == "save" {
				first.Cursor = "old-position"
				if err := resyncs.Save(t.Context(), "source", first); err != nil {
					t.Fatal(err)
				}
			} else {
				if finished, err := resyncs.Finish(t.Context(), "source", first); err != nil || finished {
					t.Fatalf("obsolete completion = %v, %v", finished, err)
				}
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = open()
			resyncs = connector.LocalResyncs{Backend: store}
			all, err = resyncs.Resyncs(t.Context(), "source")
			if err != nil || len(all) != 1 || !all[0].Owed || all[0].Generation != first.Generation+1 || all[0].Cursor != "" {
				t.Fatalf("recovered concurrent obligation = %+v, %v", all, err)
			}
			if finished, err := resyncs.Finish(t.Context(), "source", all[0]); err != nil || !finished {
				t.Fatalf("current completion = %v, %v", finished, err)
			}
			all, err = resyncs.Resyncs(t.Context(), "source")
			if err != nil || len(all) != 1 || all[0].Owed || all[0].ResyncedAt.IsZero() {
				t.Fatalf("completed obligation = %+v, %v", all, err)
			}
		})
	}
}
