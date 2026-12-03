package deletion

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/conversation"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

func localCleanup(ctx context.Context, tx pgx.Tx, backend inbox.Backend, boundary Boundary) ([]inbox.Record, error) {
	ids := make([]string, 0, len(boundary.Fences))
	sources := map[string]bool{}
	for _, f := range boundary.Fences {
		ids = append(ids, f.ID)
		source, _, _ := strings.Cut(f.Scope, "/")
		sources[source] = true
	}
	var affected []string
	if err := tx.QueryRow(ctx, `SELECT coalesce(array_agg(DISTINCT ref),'{}') FROM l0_deletions d, unnest(d.events || d.documents) ref WHERE d.id=ANY($1::text[])`, ids).Scan(&affected); err != nil {
		return nil, err
	}
	removed := map[string]bool{}
	for _, id := range affected {
		removed[id] = true
	}
	var cleanup []inbox.Record
	var after uint64
	for {
		records, err := backend.PendingThrough(ctx, boundary.Cutoff, after, 128)
		if err != nil {
			return nil, err
		}
		if len(records) == 0 {
			return cleanup, nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if record.Kind == conversation.AcceptanceKind || record.Kind == ingress.EventKind {
				outcome, err := deletedAcceptance(ctx, tx, record)
				if err != nil {
					return nil, err
				}
				if outcome.Resolved() {
					record.Outcome = outcome
					cleanup = append(cleanup, record)
				}
				continue
			}
			if record.Kind != "audit" && !strings.HasPrefix(record.Kind, "audit.") {
				continue
			}
			var payload any
			if json.Unmarshal(record.Payload, &payload) != nil {
				return nil, authorization.ErrUnsafe
			}
			refs := auditReferences(payload)
			discard := false
			for _, ref := range refs {
				if removed[ref] {
					discard = true
					break
				}
				parts := strings.SplitN(ref, ":", 3)
				if len(parts) != 3 || !sources[parts[1]] {
					continue
				}
				if parts[0] == "evt" {
					_, err := l0.New(tx).Get(ctx, ref)
					if errors.Is(err, l0.ErrDeleted) || errors.Is(err, l0.ErrRetracted) {
						discard = true
						break
					}
					if err != nil && !errors.Is(err, l0.ErrNotFound) {
						return nil, err
					}
				}
				if parts[0] == "l1" {
					_, err := l1.New(tx).Get(ctx, ref)
					if errors.Is(err, l1.ErrNotFound) {
						discard = true
						break
					}
					if err != nil {
						return nil, err
					}
				}
			}
			if discard {
				record.Outcome = inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}
				cleanup = append(cleanup, record)
			}
		}
	}
}

func deletedAcceptance(ctx context.Context, tx pgx.Tx, record inbox.Record) (inbox.Outcome, error) {
	env, err := ingress.Decode(record)
	if err != nil {
		return inbox.Outcome{}, err
	}
	outcome := inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}
	var deleted bool
	if record.Kind == ingress.EventKind {
		var event connector.Event
		if err := json.Unmarshal(env.Payload, &event); err != nil {
			return inbox.Outcome{}, err
		}
		if event.Source != env.Source {
			return inbox.Outcome{}, authorization.ErrUnsafe
		}
		outcome.Reference = connector.EventID(event.Source, event.NativeID)
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_events WHERE id=$1 AND deletion IS NOT NULL)`, outcome.Reference).Scan(&deleted)
	} else {
		var req conversation.Request
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			return inbox.Outcome{}, err
		}
		artifact := conversation.Artifact(req.Conversation, req.Exchange, req.Role)
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_events WHERE source=$1 AND artifact=$2 AND deletion IS NOT NULL)`, env.Source, artifact).Scan(&deleted)
	}
	if err != nil || !deleted {
		return inbox.Outcome{}, err
	}
	return outcome, nil
}

func auditReferences(value any) []string {
	var refs []string
	switch v := value.(type) {
	case string:
		if strings.HasPrefix(v, "evt:") || strings.HasPrefix(v, "l1:") {
			refs = append(refs, v)
		}
	case []any:
		for _, item := range v {
			refs = append(refs, auditReferences(item)...)
		}
	case map[string]any:
		for _, item := range v {
			refs = append(refs, auditReferences(item)...)
		}
	}
	return refs
}

func pendingSourcePayloads(ctx context.Context, backend inbox.Backend, cutoff uint64) (bool, error) {
	var after uint64
	for {
		records, err := backend.PendingThrough(ctx, cutoff, after, 128)
		if err != nil {
			return false, err
		}
		if len(records) == 0 {
			return false, nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if strings.HasPrefix(record.Kind, "ingest.") && record.Kind != ingress.EventKind && record.Kind != conversation.AcceptanceKind {
				return true, nil
			}
		}
	}
}
