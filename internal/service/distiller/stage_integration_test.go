//go:build integration

package distiller_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service/distiller"
)

func TestDistillerTouchesPostgresOnlyDuringAdmission(t *testing.T) {
	pool := dbtest.Scratch(t, "distill_stage")
	src := dbtest.UniqueID()
	ingest(t, pool, fixtureEvents(src))
	cfg := pool.Config()
	activity := &dbtest.Activity{}
	activity.Instrument(cfg)
	workerPool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer workerPool.Close()
	backend := controltest.Open(t)
	fence, err := backend.AcquireFence(t.Context(), "coordinator")
	if err != nil {
		t.Fatal(err)
	}
	registry, err := llm.NewFake(testRepo(src).LLM, loadFixtures(t))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- distiller.Run(ctx, testConfig(src), distiller.Deps{Control: backend,
			Pool: workerPool, Listener: listener, LLM: registry, Judgments: fixtureJev(t).judgments(),
			Pump: distiller.PumpOptions{Quiet: 100 * time.Millisecond, MaxDelay: 100 * time.Millisecond}})
	}()
	defer func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("distiller did not join its stage on cancellation")
		}
	}()
	health := func() {
		t.Helper()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+"/healthz", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatal(resp.Status)
		}
	}
	health()
	if activity.Total() != 0 {
		t.Fatalf("unadmitted service made %d Postgres operations", activity.Total())
	}
	a := control.Assignment{ID: "distillation", WindowID: "window", Participant: distiller.Name,
		Stage: control.Distill, Fence: fence, ExpiresAt: time.Now().Add(20 * time.Second)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, distiller.Name, 0, fence, a); err != nil {
		t.Fatal(err)
	}
	check, done := context.WithTimeout(t.Context(), 20*time.Second)
	defer done()
	completed, err := control.Wait[control.Completion](check, backend, control.Completions, a.ID, 0)
	if err != nil || !completed.Value.Complete {
		t.Fatalf("stage completion = %+v, %v", completed, err)
	}
	var evidence struct {
		Feed distiller.Progress
		Jobs queue.DrainResult
	}
	if err := json.Unmarshal(completed.Value.Evidence, &evidence); err != nil {
		t.Fatal(err)
	}
	if evidence.Feed.Events == 0 || evidence.Jobs.Completed != 3 || !evidence.Jobs.Complete() {
		t.Fatalf("committed stage evidence = %+v", evidence)
	}
	if activity.Queries.Load() == 0 {
		t.Fatal("admitted stage did not exercise the traced database")
	}
	before := activity.Total()
	health()
	timer := time.NewTimer(2500 * time.Millisecond)
	defer timer.Stop()
	<-timer.C
	health()
	if activity.Total() != before {
		t.Fatalf("quiet service made %d Postgres operations", activity.Total()-before)
	}
	stored, err := l1.New(pool).List(t.Context(), l1.ListOptions{Source: src})
	if err != nil || len(stored) != 3 {
		t.Fatalf("committed documents = %d, %v", len(stored), err)
	}
}
