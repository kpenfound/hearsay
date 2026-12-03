package control_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
)

const serviceToken = "test-private-service-credential-32bytes"
const aliceToken = "test-alice-producer-credential-32bytes"
const bobToken = "test-bob-producer-credential-32bytes"

func options(dir string) inbox.Options {
	return inbox.Options{Directory: dir, Deployment: "test", ConfigDigest: "digest", MaxBytes: 1 << 24,
		MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}
}

func client(t *testing.T, url, token string) *control.Client {
	t.Helper()
	c, err := control.NewClient(url, token, control.Identity{Deployment: "test", ConfigDigest: "digest"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func appendRequest(id string) inbox.AppendRequest {
	return inbox.AppendRequest{Kind: "event", Identity: id, Owner: "alice", Payload: []byte("accepted payload")}
}

func TestPrivateAuthenticationAndIsolation(t *testing.T) {
	s, err := inbox.Open(t.Context(), options(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := control.NewHandler(control.ServerOptions{Backend: s, Identity: control.Identity{Deployment: "test", ConfigDigest: "digest"},
		Credentials: map[string]control.Access{serviceToken: {Service: true}, aliceToken: {Owner: "alice"}, bobToken: {Owner: "bob"}}, MaxRequestBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	alice := client(t, server.URL, aliceToken)
	receipt, err := alice.Append(t.Context(), appendRequest("one"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		check func() error
		want  error
	}{
		{"unauthenticated", func() error {
			_, e := client(t, server.URL, strings.Repeat("x", 32)).Append(t.Context(), appendRequest("bad"))
			return e
		}, control.ErrUnauthorized},
		{"foreign receipt", func() error {
			_, e := client(t, server.URL, bobToken).LookupReceipt(t.Context(), "bob", receipt.ID)
			return e
		}, inbox.ErrNotFound},
		{"spoof owner", func() error {
			_, e := client(t, server.URL, bobToken).LookupReceipt(t.Context(), "alice", receipt.ID)
			return e
		}, inbox.ErrNotFound},
		{"spoof acceptance", func() error {
			_, e := client(t, server.URL, bobToken).Append(t.Context(), appendRequest("bad"))
			return e
		}, control.ErrUnauthorized},
		{"producer cannot replay", func() error { _, e := alice.PendingThrough(t.Context(), 100, 0, 10); return e }, control.ErrUnauthorized},
		{"oversize", func() error {
			a := appendRequest("large")
			a.Payload = make([]byte, 5000)
			_, e := alice.Append(t.Context(), a)
			return e
		}, inbox.ErrInvalid},
		{"wrong deployment", func() error {
			c, e := control.NewClient(server.URL, serviceToken, control.Identity{Deployment: "other", ConfigDigest: "digest"})
			if e != nil {
				return e
			}
			_, e = c.Stats(t.Context())
			return e
		}, control.ErrMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	record, err := alice.LookupReceipt(t.Context(), "alice", receipt.ID)
	if err != nil || record.Identity != "one" || string(record.Payload) != "accepted payload" {
		t.Fatalf("own receipt = %+v, %v", record, err)
	}
	stats, err := s.Stats(t.Context())
	if err != nil || stats.Sequence != 1 {
		t.Fatalf("refused requests changed acceptance: %+v, %v", stats, err)
	}
}

func startOwner(t *testing.T, dir string) (string, func()) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPrivateOwnerProcess$")
	cmd.Env = append(os.Environ(), "HEARSAY_TEST_OWNER_DIR="+dir)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(stdout)
	address := make(chan string, 1)
	go func() {
		if lines.Scan() {
			address <- lines.Text()
		} else {
			address <- ""
		}
	}()
	select {
	case addr := <-address:
		if !strings.HasPrefix(addr, "http://") {
			t.Fatalf("owner startup: %q", addr)
		}
		stopped := false
		stop := func() {
			if !stopped {
				stopped = true
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				_ = stdout.Close()
			}
		}
		t.Cleanup(stop)
		return addr, stop
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("private owner did not start")
		return "", func() {}
	}
}

func TestPrivateOwnerProcess(t *testing.T) {
	dir := os.Getenv("HEARSAY_TEST_OWNER_DIR")
	if dir == "" {
		return
	}
	host, err := control.OpenHost(t.Context(), options(dir), "127.0.0.1:0", serviceToken)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("http://" + host.Address().String())
	if err := host.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPrivateOwnerCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	address, kill := startOwner(t, dir)
	c := client(t, address, serviceToken)
	change, err := control.Change("cursor", "source", 0, control.Checkpoint{Cursor: "page-two", AcceptedThrough: 2})
	if err != nil {
		t.Fatal(err)
	}
	result, err := c.Accept(t.Context(), inbox.Batch{Appends: []inbox.AppendRequest{appendRequest("first"), appendRequest("second")}, Changes: []inbox.Change{change}})
	if err != nil || len(result.Receipts) != 2 {
		t.Fatalf("accept = %+v, %v", result, err)
	}
	cutoff, err := c.CaptureCutoff(t.Context(), "window")
	if err != nil || cutoff != 2 {
		t.Fatalf("cutoff = %d, %v", cutoff, err)
	}
	third, err := c.Append(t.Context(), appendRequest("later"))
	if err != nil || third.Sequence != 3 {
		t.Fatalf("later = %+v, %v", third, err)
	}
	if err = c.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: result.Receipts[0].ID, Outcome: inbox.Outcome{Status: inbox.Committed, Reference: "event-one"}}); err != nil {
		t.Fatal(err)
	}
	if err = c.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: result.Receipts[1].ID, Outcome: inbox.Outcome{Status: inbox.Retryable, Code: "database_unavailable"}}); err != nil {
		t.Fatal(err)
	}
	fence, err := c.AcquireFence(t.Context(), "coordinator-one")
	if err != nil {
		t.Fatal(err)
	}
	assignment := control.Assignment{ID: "work", WindowID: "window", Cutoff: cutoff, Stage: control.Ingest, Participant: "worker", Fence: fence}
	if _, err := control.Put(t.Context(), c, "assignment", "worker", 0, fence, assignment); err != nil {
		t.Fatal(err)
	}
	if second, err := inbox.Open(t.Context(), options(dir)); err == nil {
		second.Close()
		t.Fatal("second writer acquired ownership")
	}
	kill()
	address, kill = startOwner(t, dir)
	defer kill()
	c = client(t, address, serviceToken)
	for i, want := range []inbox.Status{inbox.Committed, inbox.Retryable} {
		got, err := c.LookupReceipt(t.Context(), "alice", result.Receipts[i].ID)
		if err != nil || got.Outcome.Status != want || got.Receipt != result.Receipts[i] || got.Identity != []string{"first", "second"}[i] {
			t.Fatalf("recovered record %d = %+v, %v", i, got, err)
		}
	}
	gotCutoff, err := c.CaptureCutoff(t.Context(), "window")
	if err != nil || gotCutoff != cutoff {
		t.Fatalf("recovered cutoff = %d, %v", gotCutoff, err)
	}
	page, err := c.PendingThrough(t.Context(), cutoff, 0, 10)
	if err != nil || len(page) != 1 || page[0].Receipt != result.Receipts[1] {
		t.Fatalf("captured unresolved page = %+v, %v", page, err)
	}
	cp, err := control.Read[control.Checkpoint](t.Context(), c, "cursor", "source")
	if err != nil || cp.Version != 1 || cp.Value.Cursor != "page-two" || cp.Value.AcceptedThrough != 2 {
		t.Fatalf("checkpoint = %+v, %v", cp, err)
	}
	work, err := control.Read[control.Assignment](t.Context(), c, "assignment", "worker")
	if err != nil || work.Value != assignment {
		t.Fatalf("assignment = %+v, %v", work, err)
	}
	retry, err := c.Append(t.Context(), appendRequest("second"))
	if err != nil || retry != result.Receipts[1] {
		t.Fatalf("lost-response retry = %+v, %v", retry, err)
	}
	if _, err := control.Put(t.Context(), c, "assignment", "worker", 0, fence, assignment); err != nil {
		t.Fatalf("message retry: %v", err)
	}
	n, err := c.Prune(t.Context(), time.Now().Add(2*time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("prune = %d, %v", n, err)
	}
	if _, err := c.LookupReceipt(t.Context(), "alice", result.Receipts[0].ID); !errors.Is(err, inbox.ErrNotFound) {
		t.Fatalf("expired lookup = %v", err)
	}
	if _, err := c.Append(t.Context(), appendRequest("first")); !errors.Is(err, inbox.ErrExpired) {
		t.Fatalf("expired retry = %v", err)
	}
	page, err = c.PendingThrough(t.Context(), third.Sequence, 0, 10)
	if err != nil || len(page) != 2 || page[0].Receipt.Sequence != 2 || page[1].Receipt.Sequence != 3 {
		t.Fatalf("retention evicted or reordered pending work: %+v, %v", page, err)
	}
}

func TestPrivateWaitCancellationAndShutdown(t *testing.T) {
	for _, mode := range []string{"update", "request cancellation", "owner shutdown"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			host, err := control.OpenHost(ctx, options(t.TempDir()), "127.0.0.1:0", serviceToken)
			if err != nil {
				t.Fatal(err)
			}
			defer host.Close()
			done := make(chan error, 1)
			go func() { done <- host.Run(ctx) }()
			c := client(t, "http://"+host.Address().String(), serviceToken)
			waitCtx, stopWait := context.WithCancel(t.Context())
			defer stopWait()
			waited := make(chan error, 1)
			go func() {
				value, err := control.Wait[control.Invalidation](waitCtx, c, "invalidation", "scope", 0)
				if err == nil && value.Value.Version != 1 {
					err = errors.New("wrong delivered invalidation")
				}
				waited <- err
			}()
			switch mode {
			case "update":
				_, err = control.Put(t.Context(), c, "invalidation", "scope", 0, 0, control.Invalidation{ID: "one", Scope: "scope", Version: 1})
				if err != nil {
					t.Fatal(err)
				}
			case "request cancellation":
				stopWait()
			case "owner shutdown":
				cancel()
			}
			select {
			case err := <-waited:
				if mode == "update" && err != nil {
					t.Fatal(err)
				}
				if mode != "update" && err == nil {
					t.Fatal("wait unexpectedly acknowledged a message")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("wait did not terminate")
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("owner did not stop")
			}
		})
	}
}

func TestProtocolVersionRefusal(t *testing.T) {
	s, err := inbox.Open(t.Context(), options(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := control.NewHandler(control.ServerOptions{Backend: s, Identity: control.Identity{Deployment: "test", ConfigDigest: "digest"}, Credentials: map[string]control.Access{serviceToken: {Service: true}}, MaxRequestBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/private/v1", strings.NewReader(`{"operation":"stats"}`))
	r.Header.Set("Authorization", "Bearer "+serviceToken)
	r.Header.Set("X-Hearsay-Protocol", "0")
	r.Header.Set("X-Hearsay-Deployment", "test")
	r.Header.Set("X-Hearsay-Config", "digest")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusConflict || body["error"] != "mismatch" {
		t.Fatalf("protocol refusal = %d %s", w.Code, w.Body.String())
	}
}
