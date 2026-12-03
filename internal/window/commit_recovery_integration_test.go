//go:build integration

package window_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/window"
)

type processPause struct {
	phase string
	once  atomic.Bool
}

func (p *processPause) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	target := "commit"
	if p.phase == "lock" {
		target = "SELECT pg_advisory_xact_lock_shared($1)"
	}
	if q.SQL == target && p.once.CompareAndSwap(false, true) {
		fmt.Fprintln(os.Stdout, "paused")
		_ = bufio.NewScanner(os.Stdin).Scan()
	}
	return ctx
}
func (*processPause) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestCommitParticipantProcess(t *testing.T) {
	address := os.Getenv("HEARSAY_COMMIT_TEST_URL")
	if address == "" {
		return
	}
	peer, err := control.NewClient(address, commitToken, control.Identity{Deployment: "test", ConfigDigest: "test"})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dbtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Tracer = &processPause{phase: os.Getenv("HEARSAY_COMMIT_TEST_PHASE")}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	kind := queue.Kind{Name: os.Getenv("HEARSAY_COMMIT_TEST_KIND")}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = control.RunParticipant(ctx, peer, "writer", []control.Stage{control.Ingest}, func(ctx context.Context, _ control.Assignment) (control.StageResult, error) {
		if os.Getenv("HEARSAY_COMMIT_TEST_PHASE") == "lock" {
			delayed, finish := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer finish()
			ctx = delayed
		}
		applied := false
		apply := func(tx pgx.Tx) error {
			applied = true
			_, err := queue.Enqueue(ctx, tx, queue.Request{Kind: kind, TargetID: "effect"})
			return err
		}
		var err error
		if os.Getenv("HEARSAY_COMMIT_TEST_PATH") == "worker" {
			err = queue.InJobTransaction(ctx, pool, apply)
		} else {
			record := inbox.Record{Receipt: inbox.Receipt{ID: kind.Name}, AppendRequest: inbox.AppendRequest{Kind: "ingest.test", Owner: "owner", Identity: "event"}}
			_, err = l0.Replay(ctx, pool, record, func(_ context.Context, tx pgx.Tx) (inbox.Outcome, error) {
				return inbox.Outcome{Status: inbox.Committed, Code: "stored"}, apply(tx)
			})
		}
		fmt.Fprintln(os.Stdout, "finished", err == nil, errors.Is(err, inbox.ErrFenced), applied)
		cancel()
		return control.StageResult{}, err
	})
	if err != nil {
		t.Fatal(err)
	}
}

const commitToken = "01234567890123456789012345678901"

func startCommitProcess(t *testing.T, address, path, phase, kind string) (io.WriteCloser, <-chan string, func()) {
	t.Helper()
	return startCommitTestProcess(t, "TestCommitParticipantProcess", "HEARSAY_COMMIT_TEST_URL=http://"+address, "HEARSAY_COMMIT_TEST_PATH="+path, "HEARSAY_COMMIT_TEST_PHASE="+phase, "HEARSAY_COMMIT_TEST_KIND="+kind)
}

func startCommitTestProcess(t *testing.T, name string, env ...string) (io.WriteCloser, <-chan string, func()) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+name+"$")
	cmd.Env = append(os.Environ(), env...)
	cmd.Stderr = os.Stderr
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := make(chan string, 20)
	scanned := make(chan struct{})
	go func() {
		defer close(scanned)
		defer close(lines)
		scanner := bufio.NewScanner(output)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	var stopped atomic.Bool
	stop := func() {
		if stopped.CompareAndSwap(false, true) {
			cancel()
			_ = cmd.Wait()
			<-scanned
			_ = input.Close()
		}
	}
	t.Cleanup(stop)
	return input, lines, stop
}

func processLine(t *testing.T, lines <-chan string, prefix string) string {
	t.Helper()
	wait, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("process exited before %q", prefix)
			}
			if strings.HasPrefix(line, prefix) {
				return line
			}
		case <-wait.Done():
			t.Fatalf("process did not report %q", prefix)
		}
	}
}

func commitOwnerOptions(directory string) inbox.Options {
	return inbox.Options{Directory: directory, Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
}

func TestCommitOwnerProcess(t *testing.T) {
	directory := os.Getenv("HEARSAY_COMMIT_OWNER_DIR")
	if directory == "" {
		return
	}
	host, err := control.OpenHost(t.Context(), commitOwnerOptions(directory), "127.0.0.1:0", commitToken)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	host.Store.SetCommitBarrier(db.CommitBarrier(dbtest.Pool(t)))
	fmt.Fprintln(os.Stdout, "owner", host.Address().String())
	if err := host.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPrivateCommitRecoveryAcrossProcesses(t *testing.T) {
	for _, tc := range []struct{ path, phase, recovery string }{
		{"replay", "commit", "reopen"},
		{"worker", "commit", "reopen"},
		{"replay", "lock", "replace"},
		{"worker", "lock", "replace"},
		{"worker", "commit", "crash"},
	} {
		t.Run(tc.path+"/"+tc.phase+"/"+tc.recovery, func(t *testing.T) {
			pool := dbtest.Pool(t)
			opts := commitOwnerOptions(t.TempDir())
			open := func() *control.Host {
				host, err := control.OpenHost(t.Context(), opts, "127.0.0.1:0", commitToken)
				if err != nil {
					t.Fatal(err)
				}
				host.Store.SetCommitBarrier(db.CommitBarrier(pool))
				return host
			}
			var host *control.Host
			stopHost := func() {}
			stopOwner := func() {}
			defer func() {
				stopHost()
				if host != nil {
					_ = host.Close()
				}
			}()
			var backend inbox.Backend
			address := ""
			if tc.recovery == "reopen" {
				input, lines, stop := startCommitTestProcess(t, "TestCommitOwnerProcess", "HEARSAY_COMMIT_OWNER_DIR="+opts.Directory)
				_ = input.Close()
				stopOwner = stop
				address = strings.TrimPrefix(processLine(t, lines, "owner "), "owner ")
				peer, err := control.NewClient("http://"+address, commitToken, control.Identity{Deployment: "test", ConfigDigest: "test"})
				if err != nil {
					t.Fatal(err)
				}
				backend = peer
			} else {
				host = open()
				stopHost = launch(t, host.Run)
				backend = host.Store
				address = host.Address().String()
			}
			fence, err := backend.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			a := control.Assignment{ID: "assignment", WindowID: "window", Participant: "writer", Stage: control.Ingest, Fence: fence, ExpiresAt: time.Now().Add(time.Minute)}
			if _, err := control.Put(t.Context(), backend, control.Assignments, a.Participant, 0, fence, a); err != nil {
				t.Fatal(err)
			}
			kind := dbtest.UniqueID()
			input, lines, stopProcess := startCommitProcess(t, address, tc.path, tc.phase, kind)
			processLine(t, lines, "paused")
			stats, err := backend.Stats(t.Context())
			if err != nil || stats.Reservations != 1 {
				t.Fatalf("paused reservations = %+v, %v", stats, err)
			}
			if tc.recovery == "crash" {
				stopProcess()
				if _, err := backend.AcquireFence(t.Context(), "replacement"); err != nil {
					t.Fatal(err)
				}
			} else if tc.phase == "lock" {
				if _, err := backend.AcquireFence(t.Context(), "replacement"); err != nil {
					t.Fatal(err)
				}
				fmt.Fprintln(input, "resume")
				if line := processLine(t, lines, "finished"); line != "finished false true false" {
					t.Fatalf("delayed transaction = %s", line)
				}
			} else {
				recovery, cancel := context.WithCancel(t.Context())
				replaced := make(chan error, 1)
				go func() { _, err := backend.AcquireFence(recovery, "replacement"); replaced <- err }()
				dbtest.WaitForLockWait(t, pool)
				status, err := window.ReadStatus(t.Context(), backend, time.Now())
				if err != nil || status.State != "blocked" || status.Failure != "ownership_commit_recovery" || status.Backlog.Fence != fence || status.StageDuration != 0 || status.Overrun != 0 {
					t.Fatalf("recovery status = %+v, %v", status, err)
				}
				cancel()
				if err := <-replaced; !errors.Is(err, context.Canceled) {
					t.Fatalf("interrupted handoff = %v", err)
				}
				stopOwner()
				host = open()
				backend = host.Store
				stopHost = launch(t, host.Run)
				stats, err = backend.Stats(t.Context())
				if err != nil || !stats.Handoff || stats.Reservations != 1 || stats.Fence != fence {
					t.Fatalf("reopened handoff = %+v, %v", stats, err)
				}
				go func() { _, err := backend.AcquireFence(t.Context(), "replacement"); replaced <- err }()
				dbtest.WaitForLockWait(t, pool)
				select {
				case err := <-replaced:
					t.Fatalf("replacement passed paused COMMIT: %v", err)
				default:
				}
				fmt.Fprintln(input, "resume")
				processLine(t, lines, "finished")
				select {
				case err := <-replaced:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("reopened recovery did not finish")
				}
			}
			stopProcess()
			poll.Within(t, "recovery retires old reservations", 5*time.Second, func() bool {
				stats, err := backend.Stats(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				return !stats.Handoff && stats.Reservations == 0 && stats.Fence > fence
			})
			var effects int
			if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM queue_job WHERE kind=$1", kind).Scan(&effects); err != nil {
				t.Fatal(err)
			}
			wantMax := 0
			if tc.recovery == "reopen" {
				wantMax = 1
			}
			if effects < 0 || effects > wantMax {
				t.Fatalf("process effects after handoff = %d, want at most %d", effects, wantMax)
			}
			if tc.path == "replay" {
				var ledger int
				if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM ingestion_replay WHERE receipt=$1", kind).Scan(&ledger); err != nil {
					t.Fatal(err)
				}
				if ledger != effects {
					t.Fatalf("replay effects=%d, ledger=%d", effects, ledger)
				}
			}
		})
	}
}

func TestReservationFreeOwnershipDoesNotOpenPostgres(t *testing.T) {
	for _, operation := range []string{"fence", "assignment"} {
		t.Run(operation, func(t *testing.T) {
			cfg, err := pgxpool.ParseConfig("postgres://unused:unused@127.0.0.1:1/unused?sslmode=disable")
			if err != nil {
				t.Fatal(err)
			}
			var operations atomic.Int64
			cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
				operations.Add(1)
				return errors.New("unexpected database wake")
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			store, err := inbox.Open(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test", MaxBytes: 1 << 20, MaxPending: 10, MaxPayload: 1 << 16, OutcomeRetention: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			store.SetCommitBarrier(db.CommitBarrier(pool))
			fence, err := store.AcquireFence(t.Context(), "owner")
			if err != nil {
				t.Fatal(err)
			}
			if operation == "fence" {
				_, err = store.AcquireFence(t.Context(), "replacement")
			} else {
				_, err = control.Put(t.Context(), store, control.Assignments, "worker", 0, fence, control.Assignment{})
			}
			if err != nil {
				t.Fatal(err)
			}
			if operations.Load() != 0 || pool.Stat().TotalConns() != 0 {
				t.Fatalf("quiet ownership opened database: %d operations", operations.Load())
			}
		})
	}
}
