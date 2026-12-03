//go:build integration

package distiller_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/distiller"
	"github.com/kpenfound/hearsay/internal/window"
)

const authorizationTestToken = "private-authorization-window-credential"

func TestSourceAuthorizationProcess(t *testing.T) {
	address := os.Getenv("HEARSAY_SOURCE_AUTH_TEST_CONTROL")
	if address == "" {
		return
	}
	client, err := control.NewClient(address, authorizationTestToken, control.Identity{Deployment: "test", ConfigDigest: "test"})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(t.Context(), os.Getenv("HEARSAY_SOURCE_AUTH_TEST_DATABASE"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	handle, err := service.SourceAuthorization(testRepo(os.Getenv("HEARSAY_SOURCE_AUTH_TEST_SOURCE")), client, pool)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(os.Stdout, "ready")
	if err := control.RunParticipant(t.Context(), client, "authorization",
		[]control.Stage{control.CaptureAuthorization, control.ReconcileAuthorization}, handle); err != nil {
		t.Fatal(err)
	}
}

type securityWindowClock struct {
	mu      sync.Mutex
	now     time.Time
	changed chan struct{}
	waiting chan time.Time
}

func (c *securityWindowClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *securityWindowClock) set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *securityWindowClock) Wait(ctx context.Context, until time.Time) error {
	select {
	case c.waiting <- until:
	default:
	}
	for {
		c.mu.Lock()
		now, changed := c.now, c.changed
		c.mu.Unlock()
		if !now.Before(until) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func startSecurityRun(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-stopped:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(10 * time.Second):
				t.Error("security participant did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitSecurityWindow(t *testing.T, backend inbox.Backend, state string) window.Progress {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var after uint64
	for {
		current, err := control.Wait[window.Progress](ctx, backend, window.StateNamespace, control.Current, after)
		if err != nil {
			t.Fatal(err)
		}
		if current.Value.State == state {
			return current.Value
		}
		after = current.Version
	}
}

func TestPrivateSecurityCompletionFollowsCommittedDistillation(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		name := "completed processing"
		if interrupted {
			name = "failed processing and coordinator restart"
		}
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Scratch(t, "security_window")
			src := dbtest.UniqueID()
			repository := testRepo(src)
			cfg := testConfig(src)
			old := fixtureEvents(src)[0]
			private := revised(old, "private", at(24))
			private.ACL = connector.ACL{{Kind: connector.ACLIdentity, Source: src, NativeID: "u1"}}
			fixtures := llm.NewFixtures()
			resolver, _ := repository.Resolver()
			budget, _ := repository.LLM.Tier(llm.TierDistill)
			seen := map[string]bool{}
			for _, root := range []connector.Event{old, private} {
				doc, err := l1.Build(l1.Input{Root: root, Resolver: resolver, Repo: repository})
				if err != nil {
					t.Fatal(err)
				}
				request := distiller.RequestFor(doc, budget.MaxTokens)
				key := llm.FixtureKey(llm.TierDistill, request)
				if !seen[key] {
					if err := fixtures.Add(llm.CompletionFixture{Tier: llm.TierDistill, Request: request,
						Response: llm.Response{JSON: json.RawMessage(`{"summary":"The engine takes a lock."}`), StopReason: llm.StopEnd}}); err != nil {
						t.Fatal(err)
					}
					seen[key] = true
				}
			}
			registry, err := llm.NewFake(repository.LLM, fixtures)
			if err != nil {
				t.Fatal(err)
			}
			transformer, err := distiller.New(pool, registry, newOutcomeJev(t).judgments(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			ingest(t, pool, []connector.Event{old})
			id := l1.DocID(src, old.Payload.Artifact)
			if _, err := transformer.Distill(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			host, err := control.OpenHost(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test",
				MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}, "127.0.0.1:0", authorizationTestToken)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = host.Close() })
			host.Store.SetCommitBarrier(db.CommitBarrier(pool))
			stopHost := startSecurityRun(t, host.Run)
			defer stopHost()
			client, err := control.NewClient("http://"+host.Address().String(), authorizationTestToken, control.Identity{Deployment: "test", ConfigDigest: "test"})
			if err != nil {
				t.Fatal(err)
			}
			digest, _ := repository.SecurityDigest()
			safety := authorization.Authority{Backend: client, Digest: digest}
			if err := safety.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, stage := range []control.Stage{control.CaptureAuthorization, control.ReconcileAuthorization} {
				if err := control.Register(t.Context(), client, control.Participant{Name: "authorization", Stage: stage}); err != nil {
					t.Fatal(err)
				}
			}
			child, cancelChild := context.WithCancel(t.Context())
			command := exec.CommandContext(child, os.Args[0], "-test.run=^TestSourceAuthorizationProcess$")
			command.Env = append(os.Environ(), "HEARSAY_SOURCE_AUTH_TEST_CONTROL=http://"+host.Address().String(),
				"HEARSAY_SOURCE_AUTH_TEST_DATABASE="+pool.Config().ConnString(), "HEARSAY_SOURCE_AUTH_TEST_SOURCE="+src)
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			command.Stderr = os.Stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { cancelChild(); _ = command.Wait() })
			ready := make(chan bool, 1)
			go func() { ready <- bufio.NewScanner(stdout).Scan() }()
			select {
			case ok := <-ready:
				if !ok {
					t.Fatal("authorization process did not start")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("authorization process did not become ready")
			}
			adapter := ingress.Events(client, connector.SourceConfig{ID: src, Containers: []string{"*"}},
				connector.Descriptor{Kinds: []connector.Kind{connector.KindIssue}}, func(string) error { return nil })
			adapter.Guard = safety.AdmissionGuard
			payload, _ := json.Marshal(private)
			receipt, err := adapter.Accept(t.Context(), "source", "private", payload)
			if err != nil {
				t.Fatal(err)
			}
			drainer := ingress.Drainer{Backend: client, Writer: &ingress.PostgresWriter{Pool: pool}, Guard: safety.ReplayGuard}
			stopIngress := startSecurityRun(t, func(ctx context.Context) error {
				return control.RunParticipant(ctx, client, "ingress", []control.Stage{control.Ingest},
					func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
						result, err := drainer.DrainThrough(ctx, a.Cutoff, a.Fence)
						return control.StageResult{Complete: err == nil && result.Complete()}, err
					})
			})
			defer stopIngress()
			first := true
			worker, err := service.GuardSecurityStage(t.Context(), repository, client,
				func(ctx context.Context, a control.Assignment) (control.StageResult, error) {
					if a.Stage == control.Distill {
						boundary, err := safety.SourceBoundaryFor(ctx, a.WindowID)
						if err != nil || len(boundary.Sources) != 1 || boundary.Sources[0].Receipt != receipt {
							return control.StageResult{}, errors.New("distillation started without exact durable source capture")
						}
						if _, err := safety.Snapshot(ctx); !errors.Is(err, authorization.ErrUnsafe) {
							return control.StageResult{}, errors.New("derived work started without serving denial")
						}
						if interrupted && first {
							first = false
							return control.StageResult{}, errors.New("interrupted downstream processing")
						}
						if _, err := transformer.Distill(ctx, id); err != nil {
							return control.StageResult{}, err
						}
					}
					return control.StageResult{Complete: true}, nil
				})
			if err != nil {
				t.Fatal(err)
			}
			stopDistill := startSecurityRun(t, func(ctx context.Context) error {
				return control.RunParticipant(ctx, client, "distiller", []control.Stage{control.Distill, control.Housekeeping}, worker)
			})
			defer stopDistill()
			stopAssert := startSecurityRun(t, func(ctx context.Context) error {
				return control.RunParticipant(ctx, client, "assert-worker", []control.Stage{control.Assert, control.Housekeeping},
					func(context.Context, control.Assignment) (control.StageResult, error) {
						return control.StageResult{Complete: true}, nil
					})
			})
			defer stopAssert()
			c := &securityWindowClock{now: time.Now(), changed: make(chan struct{}), waiting: make(chan time.Time, 10)}
			stopCoordinator := startSecurityRun(t, (window.Coordinator{Backend: client, Clock: c}).Run)
			select {
			case next := <-c.waiting:
				c.set(next)
			case <-time.After(10 * time.Second):
				t.Fatal("coordinator did not schedule")
			}
			if interrupted {
				blocked := waitSecurityWindow(t, client, "blocked")
				if blocked.Window.Stage != control.Distill {
					t.Fatalf("failure blocked wrong stage: %+v", blocked)
				}
				if _, err := safety.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
					t.Fatalf("failed processing opened serving: %v", err)
				}
				stopCoordinator()
				stopCoordinator = startSecurityRun(t, (window.Coordinator{Backend: client, Clock: c}).Run)
				c.set(blocked.RetryAt)
			}
			finished := waitSecurityWindow(t, client, "complete")
			if finished.LastSuccessful.Generation != 1 {
				t.Fatalf("completed generation = %+v", finished.LastSuccessful)
			}
			if _, err := safety.Snapshot(t.Context()); err != nil {
				t.Fatalf("verified private completion did not restore serving: %v", err)
			}
			stored, err := l1.New(pool).Get(t.Context(), id)
			if err != nil || !stored.ACL.Equal(private.ACL) {
				t.Fatalf("completed document ACL = %+v, %v", stored.ACL, err)
			}
			stopCoordinator()
		})
	}
}
