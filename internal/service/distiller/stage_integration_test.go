//go:build integration

package distiller_test

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/distiller"
	"github.com/kpenfound/hearsay/internal/service/servicetest"
)

func TestDistillerTouchesPostgresOnlyDuringAdmission(t *testing.T) {
	pool := dbtest.Scratch(t, "distill_stage")
	src := dbtest.UniqueID()
	ingest(t, pool, fixtureEvents(src))
	cfg, err := db.PoolConfig(pool.Config().ConnConfig.ConnString())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConnIdleTime = 100 * time.Millisecond
	activity := cfg.ConnConfig.Tracer.(*db.Activity)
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
	local := service.NewReadiness()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- distiller.Run(ctx, testConfig(src), distiller.Deps{Control: backend,
			Pool: workerPool, Readiness: local, Listener: listener, LLM: registry, Judgments: fixtureJev(t).judgments(),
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
	poll.Within(t, "service readiness", 5*time.Second, func() bool { return local.Status().Status == "ok" })
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	if activity.Snapshot().Reasons[db.Startup].Queries == 0 {
		t.Fatal("startup schema validation was not accounted")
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
	processed := activity.Snapshot()
	if processed.Reasons[db.Distillation].Queries == 0 || processed.Reasons[db.Demand].Queries != 0 {
		t.Fatalf("admitted stage reasons = %+v", processed.Reasons)
	}
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	current, err := control.Read[control.Assignment](t.Context(), backend, control.Assignments, distiller.Name)
	if err != nil {
		t.Fatal(err)
	}
	a.ID, a.Stage, a.ExpiresAt = "maintenance", control.Housekeeping, time.Now().Add(20*time.Second)
	if _, err := control.Put(t.Context(), backend, control.Assignments, distiller.Name, current.Version, fence, a); err != nil {
		t.Fatal(err)
	}
	maintained, err := control.Wait[control.Completion](check, backend, control.Completions, a.ID, 0)
	if err != nil || !maintained.Value.Complete {
		t.Fatalf("housekeeping = %+v, %v", maintained, err)
	}
	after := activity.Snapshot()
	if after.Reasons[db.Housekeeping].Queries == 0 || after.Reasons[db.Distillation] != processed.Reasons[db.Distillation] {
		t.Fatalf("housekeeping reasons = %+v", after.Reasons)
	}
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	stored, err := l1.New(pool).List(t.Context(), l1.ListOptions{Source: src})
	if err != nil || len(stored) != 3 {
		t.Fatalf("committed documents = %d, %v", len(stored), err)
	}
}
