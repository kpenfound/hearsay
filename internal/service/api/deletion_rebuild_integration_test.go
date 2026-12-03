//go:build integration

package api_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/deletion"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/queue"
)

func TestDeletionRebuildFailureKeepsDerivedReadsUnavailable(t *testing.T) {
	for _, state := range []string{"pending", "failed"} {
		t.Run(state, func(t *testing.T) {
			w := newWorldIn(t, dbtest.Scratch(t, "deletion_serving"))
			backend := controltest.Open(t)
			if err := w.calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			digest, err := repo(w.src).SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			requests := []struct {
				call string
				args map[string]string
			}{
				{"get_l1", map[string]string{"id": w.issue}},
				{"search", map[string]string{"scope": w.scope, "query": "lock"}},
				{"get_bundle", map[string]string{"scope": w.scope}},
			}
			for _, r := range requests {
				w.http(t, kyle, r.call, r.args)
			}
			_, err = deletion.ApplyFenced(t.Context(), w.pool, repo(w.src), safety, deletion.Request{ID: "del_pending", Operator: "kyle", Reason: "forget", Selectors: []deletion.Selector{{Event: connector.EventID(w.src, w.project+"#12")}}})
			if err != nil {
				t.Fatal(err)
			}
			if state == "failed" {
				client, err := queue.New(w.pool, queue.Config{Kind: queue.Kind{Name: "distill"}, MaxAttempts: 1})
				if err != nil {
					t.Fatal(err)
				}
				jobs, err := client.Claim(t.Context())
				if err != nil || len(jobs) != 1 {
					t.Fatalf("claim = %+v, %v", jobs, err)
				}
				if _, _, err := client.Fail(t.Context(), jobs[0], errors.New("injected rebuild failure")); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := l1.New(w.pool).Get(t.Context(), w.issue); err != nil {
				t.Fatalf("stale derived fixture vanished before rebuild: %v", err)
			}
			if err := deletion.Capture(t.Context(), safety, "rebuild", 0); err != nil {
				t.Fatal(err)
			}
			proof := []inbox.Change{{Namespace: "deletion.boundaries", Key: "rebuild", Expected: 1, CheckOnly: true}}
			if err := deletion.Complete(t.Context(), w.pool, safety, "rebuild", proof, 0); err == nil {
				t.Fatal("unrebuilt deletion completed")
			}
			for _, r := range requests {
				code, body := w.post(t, "/v1/"+r.call, kyle, string(mustJSON(t, r.args)))
				if code != http.StatusServiceUnavailable {
					t.Fatalf("%s during %s rebuild = %d %s", r.call, state, code, body)
				}
			}
		})
	}
}
