//go:build integration

package assertworker_test

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/poll"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/assertworker"
	"github.com/kpenfound/hearsay/internal/service/servicetest"
)

func TestAssertionServiceTouchesPostgresOnlyDuringAdmission(t *testing.T) {
	pool := dbtest.Scratch(t, "assert_stage")
	src := dbtest.UniqueID()
	store(t, pool, src)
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
	serviceConfig := testConfig(src)
	serviceConfig.Repo.Code = []config.CodeEntity{{ID: "code:fixture", Type: config.TypeProject}}
	local := service.NewReadiness()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- assertworker.Run(ctx, serviceConfig, assertworker.Deps{Control: backend,
			Pool: workerPool, Readiness: local, Listener: listener, LLM: registry, Judgments: newRuleJev().judgments(t)})
	}()
	defer func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("assertion service did not join its stage on cancellation")
		}
	}()
	poll.Within(t, "service readiness", 5*time.Second, func() bool { return local.Status().Status == "ok" })
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	if activity.Snapshot().Reasons[db.Startup].Queries == 0 {
		t.Fatal("startup schema validation was not accounted")
	}
	a := control.Assignment{ID: "assertions", WindowID: "window", Participant: assertworker.Name,
		Stage: control.Assert, Fence: fence, ExpiresAt: time.Now().Add(20 * time.Second)}
	if _, err := control.Put(t.Context(), backend, control.Assignments, assertworker.Name, 0, fence, a); err != nil {
		t.Fatal(err)
	}
	check, done := context.WithTimeout(t.Context(), 20*time.Second)
	defer done()
	completed, err := control.Wait[control.Completion](check, backend, control.Completions, a.ID, 0)
	if err != nil || !completed.Value.Complete {
		t.Fatalf("stage completion = %+v, %v", completed, err)
	}
	var evidence assertworker.StageEvidence
	if err := json.Unmarshal(completed.Value.Evidence, &evidence); err != nil {
		t.Fatal(err)
	}
	if evidence.Entities == 0 || evidence.Swept != 2 || evidence.Jobs.Completed != 2 ||
		evidence.Followers["hierarchy"] == 0 || evidence.Followers["commands"] == 0 || evidence.Followers["gestures"] == 0 {
		t.Fatalf("committed stage evidence = %+v", evidence)
	}
	processed := activity.Snapshot()
	if processed.Reasons[db.Assertion].Queries == 0 || processed.Reasons[db.Demand].Queries != 0 {
		t.Fatalf("admitted stage reasons = %+v", processed.Reasons)
	}
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	current, err := control.Read[control.Assignment](t.Context(), backend, control.Assignments, assertworker.Name)
	if err != nil {
		t.Fatal(err)
	}
	a.ID, a.Stage, a.ExpiresAt = "maintenance", control.Housekeeping, time.Now().Add(20*time.Second)
	if _, err := control.Put(t.Context(), backend, control.Assignments, assertworker.Name, current.Version, fence, a); err != nil {
		t.Fatal(err)
	}
	maintained, err := control.Wait[control.Completion](check, backend, control.Completions, a.ID, 0)
	if err != nil || !maintained.Value.Complete {
		t.Fatalf("housekeeping = %+v, %v", maintained, err)
	}
	after := activity.Snapshot()
	if after.Reasons[db.Housekeeping].Queries == 0 || after.Reasons[db.Assertion] != processed.Reasons[db.Assertion] {
		t.Fatalf("housekeeping reasons = %+v", after.Reasons)
	}
	servicetest.QuietAfterCleanup(t, workerPool, listener)
	assertOneTopicTwoStances(t, pool, src)
}
