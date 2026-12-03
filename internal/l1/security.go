package l1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/l0"
)

// ErrUnsafeACL means derived provenance does not prove its current serving ACL.
var ErrUnsafeACL = errors.New("derived ACL is not proven against current source access")

// VerifySourceACLs checks every derived document of or citing the selected sources.
// The caller supplies a consistent transaction and fences concurrent security mutations.
// Both retained and current revision ACLs must cover every grant the document serves.
// Canonical container grants remain subject to ReaderFor's current container resolution.
// Missing provenance and deleted or retracted current evidence refuse completion.
func (s *Store) VerifySourceACLs(ctx context.Context, sources []string) error {
	if len(sources) == 0 {
		return nil
	}
	after := ""
	for {
		page, err := s.securityPage(ctx, sources, after)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		for _, doc := range page {
			if len(doc.L0Refs) == 0 || len(doc.ACL) == 0 {
				return ErrUnsafeACL
			}
			held, err := l0.New(s.db).CurrentOf(ctx, doc.L0Refs)
			if err != nil {
				return err
			}
			for _, id := range doc.L0Refs {
				current, ok := held[id]
				if !ok || !aclCovered(doc.ACL, current.ACL) || !aclCovered(doc.ACL, current.Asked) {
					return fmt.Errorf("verifying document %s: %w", doc.ID, ErrUnsafeACL)
				}
			}
			after = doc.ID
		}
	}
}

func (s *Store) securityPage(ctx context.Context, sources []string, after string) ([]Document, error) {
	rows, err := s.db.Query(ctx, `
SELECT d.id, d.acl, d.l0_refs FROM l1_docs d
 WHERE d.id > $2 AND (d.source = ANY($1::text[]) OR EXISTS (
     SELECT 1 FROM l0_events e WHERE e.id = ANY(d.l0_refs) AND e.source = ANY($1::text[])))
 ORDER BY d.id LIMIT 128`, sources, after)
	if err != nil {
		return nil, fmt.Errorf("reading derived ACL reconciliation page: %w", err)
	}
	defer rows.Close()
	var page []Document
	for rows.Next() {
		var doc Document
		var raw []byte
		if err := rows.Scan(&doc.ID, &raw, &doc.L0Refs); err != nil {
			return nil, fmt.Errorf("reading derived ACL provenance: %w", err)
		}
		if err := json.Unmarshal(raw, &doc.ACL); err != nil {
			return nil, fmt.Errorf("decoding derived ACL: %w", err)
		}
		page = append(page, doc)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading derived ACL reconciliation: %w", err)
	}
	return page, nil
}

func aclCovered(derived, source connector.ACL) bool {
	if slices.ContainsFunc(source, func(e connector.ACLEntry) bool { return e.Kind == connector.ACLPublic }) {
		return true
	}
	for _, grant := range derived {
		if !slices.ContainsFunc(source, func(e connector.ACLEntry) bool { return sameGrant(grant, e) }) {
			return false
		}
	}
	return true
}
