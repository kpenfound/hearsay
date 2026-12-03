package deletion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

const requests = "deletion.requests"
const appliedRequests = "deletion.applied"
const boundaries = "deletion.boundaries"
const admissions = "deletion.admitted"

// ApplyFenced persists a recoverable request before admitting its authoritative mutation.
// Only trusted, validated selectors may be supplied; Guard remains an additional transaction check.
func ApplyFenced(ctx context.Context, pool *pgxpool.Pool, repo config.Repo, safety authorization.Authority, req Request) (Applied, error) {
	if len(req.Selectors) == 0 {
		return Applied{}, errors.New("a deletion needs a selector")
	}
	if req.ID == "" {
		id, err := newID()
		if err != nil {
			return Applied{}, err
		}
		req.ID = id
	}
	if err := CheckOperator(repo, req.Operator); err != nil {
		return Applied{}, err
	}
	for _, sel := range req.Selectors {
		if err := check(sel, req.Reason); err != nil {
			return Applied{}, err
		}
	}
	if err := Prepare(ctx, safety, req); err != nil {
		return Applied{}, err
	}
	if _, err := safety.Begin(ctx, req.ID, "*", authorization.Deletion); err != nil {
		return Applied{}, err
	}
	if err := admit(ctx, safety, req.ID); err != nil {
		return Applied{}, err
	}
	result, err := ApplyRequest(ctx, pool, repo, req)
	nothing := errors.Is(err, l0.ErrNothingToDelete)
	if nothing {
		result = Applied{Deletion: req.ID, Preview: Preview{Selector: req.Selectors[0]}}
	} else if err != nil {
		return Applied{}, err
	}
	_, err = control.Put(ctx, safety.Backend, appliedRequests, req.ID, 0, 0, result.Deletion)
	if err == nil && nothing {
		err = l0.ErrNothingToDelete
	}
	return result, err
}

// Recover applies journaled operator requests after admitted replay resolves earlier attempts.
// Unknown source obligations remain pending for the real source replay consumer.
func Recover(ctx context.Context, pool *pgxpool.Pool, repo config.Repo, safety authorization.Authority) error {
	pending, err := safety.Pending(ctx)
	if err != nil {
		return err
	}
	for _, f := range pending {
		if f.Kind != authorization.Deletion {
			continue
		}
		request, err := control.Read[Request](ctx, safety.Backend, requests, f.ID)
		if err != nil {
			return err
		}
		if request.Version == 0 {
			continue
		}
		if request.Value.ID != f.ID {
			return authorization.ErrUnsafe
		}
		if _, err := ApplyFenced(ctx, pool, repo, safety, request.Value); err != nil && !errors.Is(err, l0.ErrNothingToDelete) {
			return err
		}
	}
	return nil
}

// Boundary is an immutable selection of positively applied deletion obligations.
// Its cutoff bounds local residue cleanup and does not establish deletion safety.
type Boundary struct {
	Fences []authorization.Fence `json:"fences"`
	Cutoff uint64                `json:"cutoff"`
}

func admit(ctx context.Context, safety authorization.Authority, id string) error {
	prior, err := safety.Backend.LoadState(ctx, admissions, id)
	if err != nil || prior.Version != 0 {
		return err
	}
	stats, err := safety.Backend.Stats(ctx)
	if err != nil {
		return err
	}
	_, err = control.Put(ctx, safety.Backend, admissions, id, 0, 0, stats.Sequence)
	if errors.Is(err, inbox.ErrConflict) {
		return nil
	}
	return err
}

// Capture selects exact applied operator and resolved source deletions before derived work.
// A deletion waits for the source-specific payloads accepted before it took effect.
// Empty capture performs no authoritative database operation.
func Capture(ctx context.Context, safety authorization.Authority, id string, ownership uint64) error {
	prior, err := control.Read[Boundary](ctx, safety.Backend, boundaries, id)
	if err != nil || prior.Version != 0 {
		return err
	}
	guard, err := safety.VerificationGuard(ctx)
	if err != nil {
		return err
	}
	pending, err := safety.Pending(ctx)
	if err != nil {
		return err
	}
	stats, err := safety.Backend.Stats(ctx)
	if err != nil {
		return err
	}
	boundary := Boundary{Cutoff: stats.Sequence}
	oldest, err := oldestSourcePayload(ctx, safety.Backend, boundary.Cutoff)
	if err != nil {
		return err
	}
	for _, f := range pending {
		if f.Kind != authorization.Deletion {
			continue
		}
		applied, err := safety.Backend.LoadState(ctx, appliedRequests, f.ID)
		if err != nil {
			return err
		}
		var through uint64
		if applied.Version == 0 {
			receipt, err := safety.DeletionReceipt(ctx, f)
			if errors.Is(err, inbox.ErrNotFound) || errors.Is(err, authorization.ErrUnsafe) {
				continue
			}
			if err != nil {
				return err
			}
			through = receipt.Sequence
		} else {
			admitted, err := control.Read[uint64](ctx, safety.Backend, admissions, f.ID)
			if err != nil {
				return err
			}
			through = boundary.Cutoff
			if admitted.Version != 0 {
				through = admitted.Value
			}
		}
		if oldest != 0 && oldest <= through {
			continue
		}
		boundary.Fences = append(boundary.Fences, f)
	}
	slices.SortFunc(boundary.Fences, func(a, b authorization.Fence) int { return strings.Compare(a.ID, b.ID) })
	change, err := control.Change(boundaries, id, 0, boundary)
	if err != nil {
		return err
	}
	_, err = safety.Backend.Accept(ctx, inbox.Batch{Fence: ownership, Changes: []inbox.Change{guard, change}})
	return err
}

// Complete verifies authoritative deletion and derived reconciliation, removes local
// residue through the last accepted record and resolved payloads, and retires only the captured still-current fences under unchanged admission.
func Complete(ctx context.Context, pool *pgxpool.Pool, safety authorization.Authority, id string, proof []inbox.Change, ownership uint64) error {
	captured, err := control.Read[Boundary](ctx, safety.Backend, boundaries, id)
	if err != nil {
		return err
	}
	if captured.Version == 0 {
		return authorization.ErrUnsafe
	}
	remaining := make([]authorization.Fence, 0, len(captured.Value.Fences))
	for _, f := range captured.Value.Fences {
		done, err := completed(ctx, safety, f)
		if err != nil {
			return err
		}
		if !done {
			remaining = append(remaining, f)
		}
	}
	if len(remaining) == 0 {
		return nil
	}
	captured.Value.Fences = remaining
	guard, err := safety.VerificationGuard(ctx)
	if err != nil {
		return err
	}
	stats, err := safety.Backend.Stats(ctx)
	if err != nil {
		return err
	}
	captured.Value.Cutoff = max(captured.Value.Cutoff, stats.Sequence)
	tx, err := db.Begin(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, f := range captured.Value.Fences {
		done, err := completed(ctx, safety, f)
		if err != nil {
			return err
		}
		if done {
			continue
		}
		if err := verify(ctx, tx, safety, f); err != nil {
			return err
		}
	}
	residue, err := localCleanup(ctx, tx, safety.Backend, captured.Value)
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	for _, record := range residue {
		if err := safety.Backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: record.Receipt.ID, Fence: ownership, Outcome: record.Outcome}); err != nil {
			return err
		}
	}
	checks := append([]inbox.Change{guard, {Namespace: boundaries, Key: id, Expected: captured.Version, CheckOnly: true}}, proof...)
	if _, err := safety.Backend.Compact(ctx, inbox.Batch{Fence: ownership, Changes: checks}, captured.Value.Cutoff); err != nil {
		return err
	}
	for _, f := range captured.Value.Fences {
		done, err := safety.Backend.LoadState(ctx, "authorization.completed", f.ID)
		if err != nil {
			return err
		}
		if done.Version != 0 {
			var token authorization.Fence
			if json.Unmarshal(done.Data, &token) != nil || token != f {
				return authorization.ErrUnsafe
			}
			continue
		}
		if err := safety.CompleteAdmitted(ctx, f, checks, ownership); err != nil {
			return err
		}
		checks[0].Expected++
	}
	return nil
}

func verify(ctx context.Context, tx pgx.Tx, safety authorization.Authority, f authorization.Fence) error {
	request, err := safety.Backend.LoadState(ctx, requests, f.ID)
	if err != nil {
		return err
	}
	sources := []string{}
	if request.Version == 0 {
		if _, err := safety.DeletionReceipt(ctx, f); err != nil {
			return err
		}
		source, _, _ := strings.Cut(f.Scope, "/")
		sources = append(sources, source)
	} else {
		var exists, unsafe bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_deletions WHERE id=$1),
   EXISTS(SELECT 1 FROM l0_deletions d, unnest(d.documents) doc
    WHERE d.id=$1 AND NOT EXISTS(SELECT 1 FROM l0_deletion_rebuilds b WHERE b.deletion=d.id AND b.document=doc))`, f.ID).Scan(&exists, &unsafe); err != nil {
			return err
		}
		if !exists {
			var req Request
			if err := json.Unmarshal(request.Data, &req); err != nil {
				return err
			}
			p, err := walk(ctx, tx, config.Repo{}, req.Selectors, req.Reason)
			if err != nil {
				return err
			}
			var remaining bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_events WHERE id=ANY($1) AND deletion IS NULL AND kind <> 'deletion')`, p.Events).Scan(&remaining); err != nil {
				return err
			}
			if remaining {
				return authorization.ErrUnsafe
			}
		}
		if unsafe {
			return fmt.Errorf("deletion rebuild remains unverified: %w", authorization.ErrUnsafe)
		}
		var documents []string
		err := tx.QueryRow(ctx, `SELECT documents FROM l0_deletions WHERE id=$1`, f.ID).Scan(&documents)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		rebuilt, err := rebuilds(ctx, tx, f.ID, documents)
		if err != nil {
			return err
		}
		state, err := status(ctx, tx, rebuilt)
		if err != nil {
			return err
		}
		if state != StatusComplete {
			return authorization.ErrUnsafe
		}
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l2_stances s
    WHERE s.evidence && $1::text[] AND NOT s.withdrawn AND s.redacted_by IS NULL
    AND EXISTS(SELECT 1 FROM l0_deletion_rebuilds b WHERE b.deletion=$2 AND b.document=ANY(s.evidence) AND b.rebuilt_at>s.created_at)
    AND EXISTS(SELECT 1 FROM l2_stances n WHERE n.supersedes=s.id))
    OR EXISTS(SELECT 1 FROM judgment_journal WHERE documents && $1::text[])
    OR EXISTS(SELECT 1 FROM pipeline_observations WHERE documents && $1::text[])`, documents, f.ID).Scan(&unsafe); err != nil {
			return err
		}
		if unsafe {
			return authorization.ErrUnsafe
		}
		rows, err := tx.Query(ctx, `SELECT DISTINCT source FROM l0_events WHERE deletion=$1`, f.ID)
		if err != nil {
			return err
		}
		sources, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
	}
	if err := l1.New(tx).VerifySourceACLs(ctx, sources); err != nil {
		return err
	}
	var unsafe bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l1_docs d JOIN l0_events e ON e.id=ANY(d.l0_refs) WHERE e.deletion IS NOT NULL)`).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe {
		return authorization.ErrUnsafe
	}
	return nil
}

// Prepare records validated selectors before fence admission so interruption is recoverable.
func Prepare(ctx context.Context, safety authorization.Authority, req Request) error {
	_, err := control.Put(ctx, safety.Backend, requests, req.ID, 0, 0, req)
	return err
}

func completed(ctx context.Context, safety authorization.Authority, f authorization.Fence) (bool, error) {
	raw, err := safety.Backend.LoadState(ctx, "authorization.completed", f.ID)
	if err != nil || raw.Version == 0 {
		return false, err
	}
	var token authorization.Fence
	if json.Unmarshal(raw.Data, &token) != nil || token != f {
		return false, authorization.ErrUnsafe
	}
	return true, nil
}
