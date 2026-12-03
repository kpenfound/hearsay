//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/db/dbtest"
)

type accessUse struct {
	Seconds           float64 `json:"seconds"`
	Executions        int64   `json:"database_executions"`
	ConnectionsOpened int64   `json:"connections_opened"`
	ClientBytes       int64   `json:"database_client_bytes"`
	ConnectionsHeld   int64   `json:"connections_held_at_end"`
	MostHeld          int64   `json:"most_connections_held"`
	Requests          int     `json:"requests"`
	Errors            int     `json:"errors"`
	P50               float64 `json:"p50_ms,omitempty"`
	P95               float64 `json:"p95_ms,omitempty"`
	Max               float64 `json:"max_ms,omitempty"`
}

func (w *servicesWorld) measure(act func() []time.Duration) accessUse {
	total := func() (executed, opened, sent, live int64) {
		for _, name := range fourServices {
			p := w.postgres[name]
			executed, opened, sent, live = executed+p.executed.Load(), opened+p.opened.Load(), sent+p.client.Load(), live+p.live.Load()
		}
		return
	}
	stop, sampled := make(chan struct{}), make(chan int64)
	go func() {
		var most int64
		for {
			select {
			case <-stop:
				sampled <- most
				return
			case <-time.After(20 * time.Millisecond):
				_, _, _, live := total()
				most = max(most, live)
			}
		}
	}()
	executed, opened, sent, _ := total()
	began := time.Now()
	took := act()
	use := accessUse{Seconds: time.Since(began).Seconds()}
	close(stop)
	use.MostHeld = <-sampled
	afterExecuted, afterOpened, afterSent, live := total()
	use.Executions, use.ConnectionsOpened, use.ClientBytes, use.ConnectionsHeld = afterExecuted-executed, afterOpened-opened, afterSent-sent, live
	var ok []time.Duration
	for _, d := range took {
		if d < 0 {
			use.Errors++
			continue
		}
		ok = append(ok, d)
	}
	use.Requests = len(took)
	if len(ok) != 0 {
		slices.Sort(ok)
		ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
		use.P50, use.P95, use.Max = ms(ok[len(ok)/2]), ms(ok[min(len(ok)-1, len(ok)*95/100)]), ms(ok[len(ok)-1])
	}
	return use
}

func (w *servicesWorld) timedRead(call string, args any) time.Duration {
	req := w.requestAs(w.t.Context(), "kyle", "", false, call, args)
	began := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil || resp.StatusCode != http.StatusOK {
		return -1
	}
	return time.Since(began)
}

// TestCompareDatabaseAccess drives one shipped binary through idle, ingestion, warm,
// cold and burst phases over the same inputs. HEARSAY_E2E_BINARY selects the binary
// and HEARSAY_E2E_UNCOORDINATED marks one that predates the private boundary.
func TestCompareDatabaseAccess(t *testing.T) {
	binary := os.Getenv("HEARSAY_E2E_BINARY")
	if binary == "" {
		t.Skip("HEARSAY_E2E_BINARY selects the shipped binary to measure")
	}
	uncoordinated := os.Getenv("HEARSAY_E2E_UNCOORDINATED") != ""
	phase := quietFor()
	stub := &observedStub{}
	server := httptest.NewServer(stub)
	t.Cleanup(server.Close)
	tokens := serviceTokens()
	database := dbtest.Create(t, "compare")
	migrate := exec.CommandContext(t.Context(), binary, "migrate", "up")
	migrate.Env = append(os.Environ(), "HEARSAY_DATABASE_URL="+database)
	if out, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("migrating: %v\n%s", err, out)
	}
	r := newE2ERun(t, tokens)
	stack := newUnmigratedStack(t, r, writeStackConfig(t, servicesConfig(t, server.URL)), database, newWallStepClock())
	stack.binary, stack.uncoordinated, stack.env = binary, uncoordinated, serviceEnvironment(tokens)
	w := &servicesWorld{serviceStack: stack, stub: stub}
	w.start(fourServices...)
	for _, name := range fourServices {
		w.ready(name, "/readyz")
	}
	say := func(exchange, text string) bool {
		raw, _ := json.Marshal(message(exchange, text, 0))
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+w.hooks+"/hooks/kern", bytes.NewReader(raw))
		if err != nil {
			return false
		}
		req.Header.Set("Authorization", "Bearer "+tokens["kern"])
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", exchange)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode/100 == 2
	}
	if !say("x0", decided) {
		t.Fatal("the seed message was refused")
	}
	bundle := map[string]string{"scope": memoryScope}
	waitUntil(t, "the seeded content being served", 20*time.Minute, w.stderr, func() string {
		code, body := w.callAs("kyle", "", false, "get_bundle", bundle)
		if code == http.StatusOK && strings.Contains(string(body), "codename "+deletedWord) {
			return ""
		}
		time.Sleep(time.Second)
		return fmt.Sprintf("%d", code)
	})
	if !uncoordinated {
		waitUntil(t, "the seeded window's completion", 20*time.Minute, w.stderr, func() string {
			if status := w.status(); status.State != "complete" || status.LastSuccessful.Generation == 0 {
				return status.State + " " + string(status.Window.Stage)
			}
			return ""
		})
		published := w.status().LastSuccessful
		t.Logf("EVIDENCE: generation %d completed at %s on the production schedule", published.Generation, published.CompletedAt)
	}
	w.pool.Reset()
	_, opened, raw, err := w.watchFrom(t.Context(), "")
	if err != nil || opened.Cursor == "" {
		t.Fatalf("opening a watch = %s, %v", raw, err)
	}
	background, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	keep := func(act func()) {
		running.Add(1)
		go func() {
			defer running.Done()
			for background.Err() == nil {
				act()
			}
		}()
	}
	for _, name := range fourServices {
		keep(func() {
			for _, path := range []string{"/healthz", "/readyz"} {
				_, _, _ = w.probe(name, path)
			}
			time.Sleep(2 * time.Second)
		})
	}
	for range 3 {
		cursor := opened.Cursor
		keep(func() {
			code, out, _, err := w.watchFrom(background, cursor)
			if err != nil || code != http.StatusOK {
				time.Sleep(100 * time.Millisecond)
			} else if out.Cursor != "" {
				cursor = out.Cursor
			}
		})
	}
	settle := func() { time.Sleep(40 * time.Second) }
	evidence := map[string]accessUse{}
	settle()
	evidence["idle_probes_and_watches"] = w.measure(func() []time.Duration { time.Sleep(phase); return nil })
	seq := 0
	evidence["continuous_ingestion"] = w.measure(func() []time.Duration {
		var took []time.Duration
		for deadline := time.Now().Add(phase); time.Now().Before(deadline); time.Sleep(time.Second) {
			seq++
			began := time.Now()
			if !say(fmt.Sprintf("q%d", seq), fmt.Sprintf("Quiet note %d.", seq)) {
				took = append(took, -1)
				continue
			}
			took = append(took, time.Since(began))
		}
		return took
	})
	settle()
	evidence["first_cold_read_after_idle"] = w.measure(func() []time.Duration {
		return []time.Duration{w.timedRead("search", map[string]string{"scope": memoryScope, "query": "resume"})}
	})
	evidence["cold_reads"] = w.measure(func() []time.Duration {
		var took []time.Duration
		for i := range 50 {
			took = append(took, w.timedRead("search", map[string]string{"scope": memoryScope, "query": fmt.Sprintf("cold %d", i)}))
		}
		return took
	})
	for range 3 {
		w.timedRead("get_bundle", bundle)
	}
	evidence["warm_reads"] = w.measure(func() []time.Duration {
		var took []time.Duration
		for range 200 {
			took = append(took, w.timedRead("get_bundle", bundle))
		}
		return took
	})
	burst := func(args func(i int) (string, map[string]string)) accessUse {
		return w.measure(func() []time.Duration {
			var mu sync.Mutex
			var took []time.Duration
			var workers sync.WaitGroup
			for worker := range 32 {
				workers.Add(1)
				go func() {
					defer workers.Done()
					for i := range 10 {
						call, a := args(worker*10 + i)
						d := w.timedRead(call, a)
						mu.Lock()
						took = append(took, d)
						mu.Unlock()
					}
				}()
			}
			workers.Wait()
			return took
		})
	}
	evidence["warm_burst_32x10"] = burst(func(int) (string, map[string]string) { return "get_bundle", bundle })
	evidence["cold_burst_32x10"] = burst(func(i int) (string, map[string]string) {
		return "search", map[string]string{"scope": memoryScope, "query": fmt.Sprintf("burst %d", i)}
	})
	settle()
	for range 2 {
		w.timedRead("get_bundle", bundle)
	}
	evidence["warm_reads_after_idle"] = w.measure(func() []time.Duration {
		var took []time.Duration
		for deadline := time.Now().Add(phase); time.Now().Before(deadline); time.Sleep(time.Second) {
			took = append(took, w.timedRead("get_bundle", bundle))
		}
		return took
	})
	stop()
	running.Wait()
	out, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s", out)
	if path := os.Getenv("HEARSAY_E2E_REPORT"); path != "" {
		if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
