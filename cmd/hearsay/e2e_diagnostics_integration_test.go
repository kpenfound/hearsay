//go:build integration

package main

import (
	"context"
	"encoding/json"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/queue"
	"github.com/kpenfound/hearsay/internal/window"
)

func (r *e2eRun) recordFailureState(backend inbox.Backend, configDir, database string, clock window.Clock) {
	if !r.t.Failed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.t.Context()), 5*time.Second)
	defer cancel()
	status, err := window.ReadStatus(ctx, backend, clock.Now())
	r.t.Logf("failure window state: %+v; error=%v", status, err)
	for _, task := range status.Tasks {
		a, err := control.Read[control.Assignment](ctx, backend, control.Assignments, task.Assignment.Participant)
		r.t.Logf("failure assignment: version=%d admission=%+v error=%v", a.Version, a.Value, err)
		c, err := control.Read[control.Completion](ctx, backend, control.Completions, task.Assignment.ID)
		r.t.Logf("failure completion: version=%d assignment=%s participant=%s complete=%t code=%s fence=%d error=%v", c.Version, c.Value.AssignmentID, c.Value.Participant, c.Value.Complete, c.Value.Code, c.Value.Fence, err)
	}
	repo, err := config.Load(configDir)
	if err != nil {
		r.t.Logf("failure security configuration unavailable: %v", err)
	} else {
		digest, err := repo.SecurityDigest()
		if err != nil {
			r.t.Logf("failure security digest unavailable: %v", err)
		} else {
			fences, err := (authorization.Authority{Backend: backend, Digest: digest}).Pending(ctx)
			r.t.Logf("failure security fences: %+v; error=%v", fences, err)
		}
	}
	pool, err := db.Connect(ctx, database)
	if err != nil {
		r.t.Logf("failure database evidence unavailable: %v", err)
		return
	}
	defer pool.Close()
	var feed json.RawMessage
	err = pool.QueryRow(ctx, `SELECT jsonb_build_object(
  'xmin',pg_snapshot_xmin(pg_current_snapshot())::text,
  'events',(SELECT jsonb_agg(e) FROM (SELECT id,xact_id::text,seq,deletion FROM l0_events WHERE source <> 'hearsay' ORDER BY seq LIMIT 100) e),
  'cursors',(SELECT jsonb_agg(c) FROM (SELECT consumer,xact_id::text,seq FROM l0_feed_cursors ORDER BY consumer LIMIT 100) c),
  'transactions',(SELECT jsonb_agg(a) FROM (SELECT pid,datname,state,backend_xid::text,backend_xmin::text FROM pg_stat_activity WHERE backend_xid IS NOT NULL OR backend_xmin IS NOT NULL ORDER BY pid LIMIT 20) a),
  'documents',(SELECT jsonb_agg(d) FROM (SELECT id,l0_refs FROM l1_docs ORDER BY id LIMIT 100) d))`).Scan(&feed)
	r.t.Logf("failure feed/provenance: %s; error=%v", feed, err)
	for _, kind := range []queue.Kind{{Name: "distill"}, {Name: "assert", Serialized: true}} {
		client, err := queue.New(pool, queue.Config{Kind: kind})
		if err != nil {
			r.t.Logf("failure queue %s unavailable: %v", kind.Name, err)
			continue
		}
		stats, err := client.Stats(ctx)
		r.t.Logf("failure queue counts: %+v; error=%v", stats, err)
		for _, state := range []queue.State{queue.StatePending, queue.StateRunning, queue.StateFailed} {
			jobs, err := client.List(ctx, state, queue.MaxLimit)
			if err != nil {
				r.t.Logf("failure queue %s %s unavailable: %v", kind.Name, state, err)
			}
			for _, job := range jobs {
				r.t.Logf("failure job: kind=%s id=%d target=%s state=%s attempt=%d started=%s run_after=%s lease_expires=%s", kind.Name, job.ID, job.TargetID, job.State, job.Attempt, job.StartedAt, job.RunAfter, job.LeaseExpiresAt)
			}
		}
	}
	rows, err := pool.Query(ctx, `SELECT jsonb_build_object(
  'deletion',d.id,'retraction',d.retraction,'events',d.events,'documents',d.documents,
  'rebuilds',(SELECT jsonb_agg(jsonb_build_object('document',b.document,'outcome',b.outcome,'at',b.rebuilt_at)) FROM l0_deletion_rebuilds b WHERE b.deletion=d.id),
  'remaining_provenance',(SELECT jsonb_agg(jsonb_build_object('document',l.id,'refs',l.l0_refs,'at',l.distilled_at)) FROM l1_docs l WHERE l.l0_refs && d.events))
  FROM l0_deletions d ORDER BY deleted_at,d.id LIMIT 100`)
	if err != nil {
		r.t.Logf("failure deletion evidence unavailable: %v", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var evidence json.RawMessage
		if err := rows.Scan(&evidence); err != nil {
			r.t.Logf("failure deletion evidence decode: %v", err)
			return
		}
		r.t.Logf("failure deletion: %s", evidence)
	}
	if err := rows.Err(); err != nil {
		r.t.Logf("failure deletion evidence read: %v", err)
	}
}
