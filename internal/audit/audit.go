// Package audit replays durable protected-response audits during admitted windows.
package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

// Drainer uses the shared receipt ledger and security guard for ordered audit replay.
func Drainer(backend inbox.Backend, pool *pgxpool.Pool, safety authorization.Authority) *ingress.Drainer {
	return &ingress.Drainer{KindPrefix: "audit.", Backend: backend, Guard: safety.ReplayGuard,
		Writer: &ingress.PostgresWriter{Pool: pool, Replay: replay}}
}

func replay(ctx context.Context, tx pgx.Tx, kind string, env ingress.Envelope) (inbox.Outcome, error) {
	if kind != "audit.event" || env.Source != connector.SelfSource {
		return inbox.Outcome{}, inbox.ErrInvalid
	}
	var event connector.Event
	if err := json.Unmarshal(env.Payload, &event); err != nil {
		return inbox.Outcome{}, fmt.Errorf("decoding queued audit: %w", err)
	}
	if event.Source != connector.SelfSource || event.Kind != connector.KindAudit || event.NativeID != env.Identity || len(event.ACL) != 1 || event.ACL[0].Kind != connector.ACLIdentity || event.ACL[0].Source != connector.SelfSource || event.ACL[0].NativeID != env.Caller || event.Payload.Text != "" {
		return inbox.Outcome{}, inbox.ErrInvalid
	}
	var payload any
	if err := json.Unmarshal(event.Payload.Native, &payload); err != nil {
		return inbox.Outcome{}, err
	}
	deleted, err := deletedReferences(ctx, tx, payload)
	if err != nil {
		return inbox.Outcome{}, err
	}
	if deleted {
		return inbox.Outcome{Status: inbox.Terminal, Code: "deleted"}, nil
	}
	appended, err := l0.New(tx).Append(ctx, event)
	if err != nil {
		return inbox.Outcome{}, fmt.Errorf("replaying audit event: %w", err)
	}
	return inbox.Outcome{Status: inbox.Committed, Code: "stored", Reference: appended.ID}, nil
}

func deletedReferences(ctx context.Context, tx pgx.Tx, payload any) (bool, error) {
	refs := references(payload)
	if len(refs) == 0 {
		return false, nil
	}
	var deleted bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_deletions WHERE events && $1::text[])`, refs).Scan(&deleted); err != nil {
		return false, err
	}
	if deleted {
		return true, nil
	}
	for _, ref := range refs {
		if strings.HasPrefix(ref, "evt:") {
			_, err := l0.New(tx).Get(ctx, ref)
			if errors.Is(err, l0.ErrDeleted) || errors.Is(err, l0.ErrRetracted) {
				return true, nil
			}
			if err != nil && !errors.Is(err, l0.ErrNotFound) {
				return false, err
			}
		} else {
			doc, err := l1.New(tx).Get(ctx, ref)
			if errors.Is(err, l1.ErrNotFound) {
				if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM l0_deletions WHERE $1=ANY(documents))`, ref).Scan(&deleted); err != nil {
					return false, err
				}
				if deleted {
					return true, nil
				}
				continue
			}
			if err != nil {
				return false, err
			}
			for _, id := range doc.L0Refs {
				_, err := l0.New(tx).Get(ctx, id)
				if errors.Is(err, l0.ErrDeleted) || errors.Is(err, l0.ErrRetracted) {
					return true, nil
				}
				if err != nil && !errors.Is(err, l0.ErrNotFound) {
					return false, err
				}
			}
		}
	}
	return false, nil
}

func references(value any) []string {
	var out []string
	switch v := value.(type) {
	case string:
		if strings.HasPrefix(v, "evt:") || strings.HasPrefix(v, "l1:") {
			out = append(out, v)
		}
	case []any:
		for _, item := range v {
			out = append(out, references(item)...)
		}
	case map[string]any:
		for _, item := range v {
			out = append(out, references(item)...)
		}
	}
	return out
}
