package control_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/poll"
)

func TestParticipantAdmissionAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result control.StageResult
		fail   bool
	}{
		{"committed", control.StageResult{Complete: true, Evidence: []byte("committed ids")}, false},
		{"deferred", control.StageResult{Code: "work_deferred", Evidence: []byte("retry time")}, false},
		{"failure", control.StageResult{Complete: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			fence, err := store.AcquireFence(t.Context(), "coordinator")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
				Fence: fence, Stage: control.Distill, ExpiresAt: time.Now().Add(time.Minute)}
			var calls atomic.Int64
			start := func() func() {
				ctx, cancel := context.WithCancel(t.Context())
				stopped := make(chan error, 1)
				go func() {
					stopped <- control.RunParticipant(ctx, store, "worker", []control.Stage{control.Distill},
						func(context.Context, control.Assignment) (control.StageResult, error) {
							calls.Add(1)
							if tc.fail {
								return tc.result, errors.New("failed business transaction")
							}
							return tc.result, nil
						})
				}()
				return func() {
					cancel()
					select {
					case err := <-stopped:
						if err != nil {
							t.Errorf("RunParticipant = %v", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("participant did not stop")
					}
				}
			}
			stop := start()
			if _, err := control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, a); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			completion, err := control.Wait[control.Completion](ctx, store, control.Completions, a.ID, 0)
			if err != nil {
				t.Fatal(err)
			}
			if completion.Value.Complete != (tc.result.Complete && !tc.fail) ||
				completion.Value.Fence != fence || completion.Value.WindowID != a.WindowID {
				t.Fatalf("completion = %+v", completion.Value)
			}
			if tc.fail && completion.Value.Code != "stage_failed" {
				t.Fatalf("failed stage = %+v", completion.Value)
			}
			stop()
			stop = start()
			defer stop()
			current, err := control.Read[control.Assignment](t.Context(), store, control.Assignments, "worker")
			if err != nil {
				t.Fatal(err)
			}
			a.ID = "next"
			if _, err := control.Put(t.Context(), store, control.Assignments, "worker", current.Version, fence, a); err != nil {
				t.Fatal(err)
			}
			if _, err := control.Wait[control.Completion](ctx, store, control.Completions, a.ID, 0); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 2 {
				t.Fatalf("handler calls = %d, want exactly one per assignment across restart", calls.Load())
			}
		})
	}
}

func TestParticipantStopsOwnedWorkBeforeReporting(t *testing.T) {
	for _, reason := range []string{"expiry", "revocation", "fence", "cancellation"} {
		t.Run(reason, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			fence, _ := store.AcquireFence(t.Context(), "coordinator")
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
				Fence: fence, Stage: control.Assert, ExpiresAt: time.Now().Add(time.Minute)}
			if reason == "expiry" {
				a.ExpiresAt = time.Now().Add(250 * time.Millisecond)
			}
			version, err := control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, a)
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			joined := make(chan struct{})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan error, 1)
			go func() {
				stopped <- control.RunParticipant(ctx, store, "worker", []control.Stage{control.Assert},
					func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
						close(started)
						<-ctx.Done()
						close(joined)
						return control.StageResult{Complete: true}, nil
					})
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not start")
			}
			switch reason {
			case "revocation":
				a.ID = "revoked"
				a.ExpiresAt = time.Now().Add(-time.Second)
				if _, err := control.Put(t.Context(), store, control.Assignments, "worker", version, fence, a); err != nil {
					t.Fatal(err)
				}
			case "fence":
				if _, err := store.AcquireFence(t.Context(), "replacement"); err != nil {
					t.Fatal(err)
				}
			case "cancellation":
				cancel()
			}
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("owned work survived admission loss")
			}
			if reason == "expiry" {
				check, done := context.WithTimeout(t.Context(), 5*time.Second)
				defer done()
				c, err := control.Wait[control.Completion](check, store, control.Completions, "assignment", 0)
				if err != nil || c.Value.Complete {
					t.Fatalf("expired stage completion = %+v, %v", c, err)
				}
				cancel()
			}
			cancel()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("participant did not stop")
			}
			c, err := control.Read[control.Completion](t.Context(), store, control.Completions, "assignment")
			if err != nil || c.Value.Complete {
				t.Fatalf("lost admission completion = %+v, %v", c, err)
			}
		})
	}
}

func TestParticipantRefusesUnadmittedWork(t *testing.T) {
	for _, reason := range []string{"absent", "expired", "unbounded", "foreign", "unsupported", "stale fence"} {
		t.Run(reason, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			fence, _ := store.AcquireFence(t.Context(), "coordinator")
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
				Fence: fence, Stage: control.Assert, ExpiresAt: time.Now().Add(time.Minute)}
			switch reason {
			case "expired":
				a.ExpiresAt = time.Now().Add(-time.Second)
			case "unbounded":
				a.ExpiresAt = time.Time{}
			case "foreign":
				a.Participant = "other"
			case "unsupported":
				a.Stage = control.Ingest
			}
			if reason != "absent" {
				if _, err := control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, a); err != nil {
					t.Fatal(err)
				}
			}
			if reason == "stale fence" {
				if _, err := store.AcquireFence(t.Context(), "replacement"); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			err = control.RunParticipant(ctx, store, "worker", []control.Stage{control.Assert},
				func(context.Context, control.Assignment) (control.StageResult, error) {
					t.Error("handler executed without a live assignment")
					return control.StageResult{Complete: true}, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParticipantReplicasDoNotOverlap(t *testing.T) {
	store, err := inbox.Open(t.Context(), options(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	fence, _ := store.AcquireFence(t.Context(), "coordinator")
	a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "worker",
		Fence: fence, Stage: control.Assert, ExpiresAt: time.Now().Add(time.Minute)}
	if _, err := control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, a); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int64
	started, release := make(chan struct{}, 2), make(chan struct{})
	stopped := make(chan error, 2)
	for range 2 {
		go func() {
			stopped <- control.RunParticipant(ctx, store, "worker", []control.Stage{control.Assert},
				func(context.Context, control.Assignment) (control.StageResult, error) {
					calls.Add(1)
					started <- struct{}{}
					<-release
					return control.StageResult{Complete: true}, nil
				})
		}()
	}
	poll.Until(t, "one admitted replica", func() bool { return calls.Load() > 0 })
	close(release)
	check, done := context.WithTimeout(t.Context(), 5*time.Second)
	defer done()
	if _, err := control.Wait[control.Completion](check, store, control.Completions, a.ID, 0); err != nil {
		t.Fatal(err)
	}
	cancel()
	for range 2 {
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want one exclusive execution", calls.Load())
	}
}
