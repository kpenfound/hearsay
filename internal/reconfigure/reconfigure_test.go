package reconfigure_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/config/configtest"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/reconfigure"
	"github.com/kpenfound/hearsay/internal/service/connectors"
	"github.com/kpenfound/hearsay/internal/window"
)

const baseScope = "id: eng\nsources: [github]\n"

func load(t *testing.T, files map[string]string) config.Repo {
	t.Helper()
	all := map[string]string{
		"sources/github.yaml": "id: github\ntype: github\ncontainers: [acme/api, acme/web]\n",
		"scopes/eng.yaml":     baseScope,
		"principals/p.yaml":   "- id: kyle\n  identities: [{source: github, native_id: u1}]\n",
	}
	for name, body := range files {
		all[name] = body
		if body == "" {
			delete(all, name)
		}
	}
	repo, err := config.Load(configtest.Write(t, all))
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func previous(t *testing.T) config.Repo { return load(t, nil) }

func reduced(t *testing.T) config.Repo {
	return load(t, map[string]string{"principals/p.yaml": "- id: sam\n  identities: [{source: github, native_id: u2}]\n"})
}

func added(t *testing.T) config.Repo {
	return load(t, map[string]string{"sources/other.yaml": "id: other\ntype: github\ncontainers: [acme/other]\n"})
}

func digest(t *testing.T, repo config.Repo) string {
	t.Helper()
	out, err := repo.SecurityDigest()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func storage(dir string) inbox.Options {
	return inbox.Options{Directory: dir, Deployment: "team", MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
}

func openAt(t *testing.T, dir, bound string) *inbox.Store {
	t.Helper()
	opts := storage(dir)
	opts.ConfigDigest = bound
	store, err := inbox.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func pass(_ context.Context, _ string, transition func() error) error { return transition() }

var delivery = ingress.Envelope{Kind: "ingest.event", Source: "github", Caller: "hook", Identity: "delivery-1", Payload: []byte(`{"kind":"issue"}`)}

func accept(ctx context.Context, a authorization.Authority, env ingress.Envelope) (inbox.Receipt, error) {
	raw, err := json.Marshal(env)
	if err != nil {
		return inbox.Receipt{}, err
	}
	return a.AdmissionGuard(ctx, env, func(ctx context.Context) (inbox.Receipt, error) {
		return a.Backend.Append(ctx, inbox.AppendRequest{Kind: env.Kind, Owner: ingress.Owner(env.Source, env.Caller), Identity: env.Identity, Payload: raw})
	})
}

type retained struct {
	ingest, audit, done inbox.Receipt
	cutoff, fence       uint64
	permit              inbox.CommitPermit
	trust               authorization.Stamp
}

func populate(t *testing.T, dir string, repo config.Repo) retained {
	t.Helper()
	ctx := t.Context()
	store := openAt(t, dir, digest(t, repo))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	a := authorization.Authority{Backend: store, Digest: digest(t, repo)}.WithSources(repo.Sources)
	if err := a.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var r retained
	var err error
	if r.trust, err = a.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if r.audit, err = store.Append(ctx, inbox.AppendRequest{Kind: "audit.read", Owner: "api", Identity: "audit-1", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if r.done, err = store.Append(ctx, inbox.AppendRequest{Kind: "audit.read", Owner: "api", Identity: "audit-0", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: r.done.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: "row"}}); err != nil {
		t.Fatal(err)
	}
	if r.ingest, err = accept(ctx, a, delivery); err != nil {
		t.Fatal(err)
	}
	if err := (connector.LocalCursors{Backend: store}).Save(ctx, "github", connector.BackfillState{Events: 7}); err != nil {
		t.Fatal(err)
	}
	resyncs := connector.LocalResyncs{Backend: store}
	if err := a.ResyncAdmission(ctx, "github", "acme/api", func(ctx context.Context) error { return resyncs.Owe(ctx, "github", "acme/api") }); err != nil {
		t.Fatal(err)
	}
	for _, p := range []control.Participant{
		{Name: connectors.SourcesParticipant([]string{"github"}), Stage: control.Sources},
		{Name: "api-reads", Stage: control.Projection},
	} {
		if err := control.Register(ctx, store, p); err != nil {
			t.Fatal(err)
		}
	}
	registry, err := control.Read[[]control.Participant](ctx, store, control.Registry, control.Current)
	if err != nil {
		t.Fatal(err)
	}
	if r.fence, err = store.AcquireFence(ctx, "previous-owner"); err != nil {
		t.Fatal(err)
	}
	if r.cutoff, err = store.CaptureCutoff(ctx, "20260101T0000Z"); err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Add(time.Hour)
	assignment := control.Assignment{ID: "assignment", WindowID: "20260101T0000Z", Cutoff: r.cutoff, Stage: control.Distill, Participant: "distiller", Fence: r.fence, Generation: 4, ExpiresAt: expires}
	version, err := control.Put(ctx, store, control.Assignments, "distiller", 0, r.fence, assignment)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Put(ctx, store, "stage_executions", "distiller", 0, r.fence, map[string]any{"assignment_id": "assignment", "instance": "old", "expires_at": expires}); err != nil {
		t.Fatal(err)
	}
	progress := window.Progress{Window: control.Window{ID: "20260101T0000Z", Cutoff: r.cutoff, Fence: r.fence, Stage: control.Distill, StartedAt: time.Now()},
		Captured: true, Participants: registry.Value, Tasks: []window.Task{{Assignment: assignment}}, Generation: 4, State: "active",
		LastSuccessful: control.PublishGeneration{WindowID: "20251231T2345Z", Generation: 3}}
	if _, err := control.Put(ctx, store, window.StateNamespace, control.Current, 0, r.fence, progress); err != nil {
		t.Fatal(err)
	}
	if r.permit, err = store.ReserveCommit(ctx, inbox.CommitRequest{ID: "commit", Fence: r.fence, Participant: "distiller", AssignmentID: "assignment", AssignmentVersion: version}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Mutate(ctx); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestChangedConfigurationKeepsRetainedState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		next    func(*testing.T) config.Repo
		sources []string
	}{
		{name: "permission reduction", next: reduced},
		{name: "added source", next: added},
		{name: "added source outside the selection", next: added, sources: []string{"github"}},
		{name: "same configuration recovery", next: previous},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			before := previous(t)
			kept := populate(t, dir, before)
			next := tc.next(t)
			request := reconfigure.Request{Previous: before, Next: next, Sources: tc.sources, Storage: storage(dir), Barrier: pass}
			crossed := 0
			request.Barrier = func(_ context.Context, deployment string, transition func() error) error {
				crossed++
				if deployment != "team" {
					t.Errorf("barrier deployment = %q", deployment)
				}
				return transition()
			}
			result, err := reconfigure.Apply(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			if !result.Applied || result.Released != 1 || result.Pending != 2 || crossed != 1 {
				t.Fatalf("transition = %+v after %d barriers", result, crossed)
			}
			moved := digest(t, next)
			if moved != digest(t, before) {
				again, err := reconfigure.Apply(ctx, request)
				if err != nil || again.Applied {
					t.Fatalf("repeated transition = %+v, %v", again, err)
				}
				opts := storage(dir)
				opts.ConfigDigest = digest(t, before)
				if store, err := inbox.Open(ctx, opts); err == nil {
					_ = store.Close()
					t.Fatal("previous configuration reopened moved storage")
				}
			}
			store := openAt(t, dir, moved)
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()
			for _, r := range []struct {
				owner   string
				receipt inbox.Receipt
				status  inbox.Status
			}{{ingress.Owner("github", "hook"), kept.ingest, inbox.Pending}, {"api", kept.audit, inbox.Pending}, {"api", kept.done, inbox.Committed}} {
				record, err := store.LookupReceipt(ctx, r.owner, r.receipt.ID)
				if err != nil || record.Receipt != r.receipt || record.Outcome.Status != r.status {
					t.Fatalf("retained receipt %+v = %+v, %v", r.receipt, record.Outcome, err)
				}
			}
			if cursor, err := (connector.LocalCursors{Backend: store}).Load(ctx, "github"); err != nil || cursor.Events != 7 {
				t.Fatalf("source checkpoint = %+v, %v", cursor, err)
			}
			if owed, err := (connector.LocalResyncs{Backend: store}).Resyncs(ctx, "github"); err != nil || len(owed) != 1 || !owed[0].Owed {
				t.Fatalf("resync obligation = %+v, %v", owed, err)
			}
			if err := store.ValidateCommit(ctx, kept.permit); !errors.Is(err, inbox.ErrFenced) {
				t.Fatalf("stopped worker kept commit eligibility: %v", err)
			}
			stats, err := store.Stats(ctx)
			if err != nil || stats.Reservations != 0 || stats.Handoff || stats.Fence <= kept.fence {
				t.Fatalf("ownership after transition = %+v, %v", stats, err)
			}
			progress, err := control.Read[window.Progress](ctx, store, window.StateNamespace, control.Current)
			if err != nil || progress.Value.Window.ID != "20260101T0000Z" || progress.Value.Window.Cutoff != kept.cutoff ||
				progress.Value.Window.Stage != control.Ingest || progress.Value.Generation != 4 || len(progress.Value.Tasks) != 0 || progress.Value.LastSuccessful.Generation != 3 {
				t.Fatalf("window after transition = %+v, %v", progress.Value, err)
			}
			hosted := tc.sources
			if hosted == nil {
				hosted = ids(next)
			}
			want := control.Participant{Name: connectors.SourcesParticipant(hosted), Stage: control.Sources}
			registry, err := control.Read[[]control.Participant](ctx, store, control.Registry, control.Current)
			if err != nil || len(registry.Value) != 2 || !slices.Contains(registry.Value, want) || !slices.Contains(progress.Value.Participants, want) {
				t.Fatalf("participants after transition = %+v / %+v, %v", registry.Value, progress.Value.Participants, err)
			}
			lease, err := control.Read[struct {
				ExpiresAt time.Time `json:"expires_at"`
			}](ctx, store, "stage_executions", "distiller")
			if err != nil || !lease.Value.ExpiresAt.IsZero() {
				t.Fatalf("stopped worker kept its execution lease: %+v, %v", lease, err)
			}

			a := authorization.Authority{Backend: store, Digest: moved}.WithSources(next.Sources)
			if _, err := a.Mutate(ctx); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("work admitted before retained obligations were fenced: %v", err)
			}
			if err := a.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("configuration change reopened serving: %v", err)
			}
			if _, err := a.AppendAuditAt(ctx, kept.trust, inbox.AppendRequest{Kind: "audit.read", Owner: "api", Identity: "stale", Payload: []byte(`{}`)}); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("retired trust appended an audit: %v", err)
			}
			if again, err := accept(ctx, a, delivery); err != nil || again != kept.ingest {
				t.Fatalf("retried delivery = %+v, %v; want %+v", again, err, kept.ingest)
			}
			settle(t, a, store, kept, "20260101T0000Z")
			if stamp, err := a.Snapshot(ctx); err != nil || stamp.TrustID == kept.trust.TrustID || stamp.RedactionEpoch <= kept.trust.RedactionEpoch {
				t.Fatalf("trust after verified reconciliation = %+v, %v", stamp, err)
			}
		})
	}
}

func ids(repo config.Repo) []string {
	var out []string
	for _, s := range repo.Sources {
		out = append(out, s.ID)
	}
	return out
}

func settle(t *testing.T, a authorization.Authority, store *inbox.Store, kept retained, windowID string) {
	t.Helper()
	ctx := t.Context()
	record, err := store.LookupReceipt(ctx, ingress.Owner("github", "hook"), kept.ingest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ReplayGuard(ctx, record, func(ctx context.Context) error {
		return store.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: kept.ingest.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Code: "stored"}})
	}); err != nil {
		t.Fatal(err)
	}
	resyncs := connector.LocalResyncs{Backend: store}
	owed, err := resyncs.Resyncs(ctx, "github")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resyncs.Finish(ctx, "github", owed[0]); err != nil {
		t.Fatal(err)
	}
	settled, err := resyncs.Resyncs(ctx, "github")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CompleteResync(ctx, "github", settled[0]); err != nil {
		t.Fatal(err)
	}
	ready, err := a.SourceCompletions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var fences []authorization.Fence
	for _, source := range ready {
		fences = append(fences, source.Fence)
	}
	boundary, err := a.CaptureSources(ctx, windowID, fences)
	if err != nil {
		t.Fatal(err)
	}
	guard, err := a.VerificationGuard(ctx)
	if err != nil {
		t.Fatal(err)
	}
	proof := []inbox.Change{{Namespace: "connector.resync", Key: "github", Expected: 2, CheckOnly: true}}
	state, err := store.LoadState(ctx, "connector.resync", "github")
	if err != nil {
		t.Fatal(err)
	}
	proof[0].Expected = state.Version
	if err := a.CompleteSources(ctx, boundary, guard, proof, 0); err != nil {
		t.Fatal(err)
	}
}

func TestTransitionRefusesWorkTheNextConfigurationCannotSettle(t *testing.T) {
	for _, tc := range []struct {
		name    string
		files   map[string]string
		sources []string
		want    string
	}{
		{"removed source", map[string]string{
			"sources/github.yaml": "", "sources/other.yaml": "id: other\ntype: github\ncontainers: [acme/other]\n",
			"scopes/eng.yaml": "id: eng\nsources: [other]\n", "principals/p.yaml": "- id: kyle\n  identities: [{source: other, native_id: u1}]\n"}, nil, "accepted records"},
		{"removed container", map[string]string{"sources/github.yaml": "id: github\ntype: github\ncontainers: [acme/web]\n"}, nil, "security obligation"},
		{"source left out of the selection", map[string]string{"sources/other.yaml": "id: other\ntype: github\ncontainers: [acme/other]\n"}, []string{"other"}, "accepted records"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			before := previous(t)
			kept := populate(t, dir, before)
			request := reconfigure.Request{Previous: before, Next: load(t, tc.files), Sources: tc.sources, Storage: storage(dir), Barrier: pass}
			if _, err := reconfigure.Apply(t.Context(), request); !errors.Is(err, reconfigure.ErrUnsettled) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("transition = %v", err)
			}
			unchanged(t, dir, before, kept)
		})
	}
}

func unchanged(t *testing.T, dir string, repo config.Repo, kept retained) {
	t.Helper()
	store := openAt(t, dir, digest(t, repo))
	defer func() { _ = store.Close() }()
	stats, err := store.Stats(t.Context())
	if err != nil || stats.Fence != kept.fence || stats.Reservations != 1 || stats.Pending != 2 {
		t.Fatalf("refused transition changed ownership: %+v, %v", stats, err)
	}
	obligations, err := authorization.ReadObligations(t.Context(), store)
	if err != nil || obligations.Reservations != 1 {
		t.Fatalf("refused transition changed reservations: %+v, %v", obligations, err)
	}
}

func TestTransitionFailsClosed(t *testing.T) {
	offline := errors.New("database unavailable")
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *reconfigure.Request)
		want   error
	}{
		{"no commit barrier", func(_ *testing.T, r *reconfigure.Request) { r.Barrier = nil }, inbox.ErrRecovery},
		{"unavailable commit barrier", func(_ *testing.T, r *reconfigure.Request) {
			r.Barrier = func(context.Context, string, func() error) error { return offline }
		}, offline},
		{"another previous configuration", func(t *testing.T, r *reconfigure.Request) { r.Previous = reduced(t); r.Next = r.Previous }, inbox.ErrConflict},
		{"another deployment", func(_ *testing.T, r *reconfigure.Request) { r.Storage.Deployment = "elsewhere" }, inbox.ErrConflict},
		{"a missing store", func(t *testing.T, r *reconfigure.Request) { r.Storage.Directory = t.TempDir() }, inbox.ErrStorage},
		{"a running owner", func(t *testing.T, r *reconfigure.Request) {
			store := openAt(t, r.Storage.Directory, digest(t, r.Previous))
			t.Cleanup(func() { _ = store.Close() })
		}, inbox.ErrStorage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			before := previous(t)
			kept := populate(t, dir, before)
			request := reconfigure.Request{Previous: before, Next: reduced(t), Storage: storage(dir), Barrier: pass}
			tc.change(t, &request)
			if _, err := reconfigure.Apply(t.Context(), request); !errors.Is(err, tc.want) {
				t.Fatalf("transition = %v, want %v", err, tc.want)
			}
			if tc.name != "a running owner" {
				unchanged(t, dir, before, kept)
			}
		})
	}
}

func TestStaleClientIsRefusedAfterTransition(t *testing.T) {
	dir := t.TempDir()
	before, next := previous(t), reduced(t)
	populate(t, dir, before)
	if _, err := reconfigure.Apply(t.Context(), reconfigure.Request{Previous: before, Next: next, Storage: storage(dir), Barrier: pass}); err != nil {
		t.Fatal(err)
	}
	store := openAt(t, dir, digest(t, next))
	defer func() { _ = store.Close() }()
	const token = "private-reconfigure-test-credential"
	handler, err := control.NewHandler(control.ServerOptions{Backend: store, Identity: control.Identity{Deployment: "team", ConfigDigest: digest(t, next)},
		Credentials: map[string]control.Access{token: {Service: true}}, MaxRequestBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	for _, tc := range []struct {
		name  string
		bound string
		ok    bool
	}{{"previous configuration", digest(t, before), false}, {"next configuration", digest(t, next), true}} {
		t.Run(tc.name, func(t *testing.T) {
			client, err := control.NewClient(server.URL, token, control.Identity{Deployment: "team", ConfigDigest: tc.bound})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Stats(t.Context()); (err == nil) != tc.ok {
				t.Fatalf("private call = %v", err)
			}
		})
	}
}

// TestTransitionProcess applies a transition and reports where it stops.
func TestTransitionProcess(t *testing.T) {
	dir := os.Getenv("HEARSAY_RECONFIGURE_DIRECTORY")
	if dir == "" {
		return
	}
	before, err := config.Load(os.Getenv("HEARSAY_RECONFIGURE_PREVIOUS"))
	if err != nil {
		t.Fatal(err)
	}
	next, err := config.Load(os.Getenv("HEARSAY_RECONFIGURE_NEXT"))
	if err != nil {
		t.Fatal(err)
	}
	committed := os.Getenv("HEARSAY_RECONFIGURE_STOP") == "after commit"
	_, err = reconfigure.Apply(t.Context(), reconfigure.Request{Previous: before, Next: next, Storage: storage(dir),
		Barrier: func(_ context.Context, _ string, transition func() error) error {
			if committed {
				if err := transition(); err != nil {
					return err
				}
			}
			fmt.Fprintln(os.Stdout, "stopped")
			<-t.Context().Done()
			return t.Context().Err()
		}})
	t.Fatal(err)
}

func TestKilledTransitionIsAllOrNothing(t *testing.T) {
	for _, stop := range []string{"before commit", "after commit"} {
		t.Run(stop, func(t *testing.T) {
			dir := t.TempDir()
			before, next := previous(t), reduced(t)
			kept := populate(t, dir, before)
			command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTransitionProcess$")
			command.Env = append(os.Environ(), "HEARSAY_RECONFIGURE_DIRECTORY="+dir, "HEARSAY_RECONFIGURE_PREVIOUS="+before.Path,
				"HEARSAY_RECONFIGURE_NEXT="+next.Path, "HEARSAY_RECONFIGURE_STOP="+stop)
			output, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			ready := make(chan string, 1)
			go func() {
				scanner := bufio.NewScanner(output)
				scanner.Scan()
				ready <- scanner.Text()
			}()
			select {
			case line := <-ready:
				if line != "stopped" {
					t.Errorf("transition process reported %q", line)
				}
			case <-time.After(10 * time.Second):
				t.Error("transition process did not reach its barrier")
			}
			_ = command.Process.Kill()
			_ = command.Wait()
			if stop == "before commit" {
				unchanged(t, dir, before, kept)
			}
			result, err := reconfigure.Apply(t.Context(), reconfigure.Request{Previous: before, Next: next, Storage: storage(dir), Barrier: pass})
			if err != nil || result.Applied != (stop == "before commit") {
				t.Fatalf("recovered transition = %+v, %v", result, err)
			}
			store := openAt(t, dir, digest(t, next))
			defer func() { _ = store.Close() }()
			if stats, err := store.Stats(t.Context()); err != nil || stats.Pending != 2 || stats.Fence != kept.fence+1 {
				t.Fatalf("recovered storage = %+v, %v", stats, err)
			}
		})
	}
}
