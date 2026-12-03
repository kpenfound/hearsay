package l0

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/kpenfound/hearsay/internal/connector"
)

// HeldAccess is an access list current visible revisions carry in a container.
// Artifact is empty when the entry describes the container rather than one
// artifact of it.
type HeldAccess struct {
	Source, Container, Artifact string
	ACL                         connector.ACL
	// Artifacts is how many artifacts the entry describes.
	Artifacts int
}

const heldSQL = `
SELECT DISTINCT ON (e.source, e.artifact) e.source, e.artifact, e.payload->'container'->>'native_id' AS container, e.acl
  FROM l0_events e
 WHERE e.source = ANY($1::text[]) AND e.kind <> 'tombstone' AND ` + visibleSQL + `
 ORDER BY e.source, e.artifact, e.revision_edited_at DESC NULLS LAST, e.seq DESC`

// HeldLists returns every distinct access list of each container of these
// sources: what [Store.ContainerAccess] returns, for all of them at once.
func (s *Store) HeldLists(ctx context.Context, sources []string) ([]HeldAccess, error) {
	return s.held(ctx, `SELECT h.source, h.container, '', h.acl, count(*) FROM (`+heldSQL+`) h
 WHERE h.container IS NOT NULL GROUP BY h.source, h.container, h.acl`, sources)
}

// HeldArtifacts returns the access list of each artifact these sources hold in
// the containers given as parallel lists, up to limit. No containers means all.
func (s *Store) HeldArtifacts(ctx context.Context, sources []string, in []connector.ContainerRef, limit int) ([]HeldAccess, error) {
	var of, containers []string
	for _, ref := range in {
		of, containers = append(of, ref.Source), append(containers, ref.NativeID)
	}
	return s.held(ctx, `SELECT h.source, h.container, h.artifact, h.acl, 1 FROM (`+heldSQL+`) h
 WHERE h.container IS NOT NULL AND (cardinality($2::text[]) = 0 OR EXISTS (
     SELECT 1 FROM unnest($2::text[], $3::text[]) AS c(source, container)
      WHERE c.source = h.source AND c.container = h.container))
 LIMIT $4`, sources, append([]string{}, of...), append([]string{}, containers...), limit)
}

func (s *Store) held(ctx context.Context, sql string, args ...any) ([]HeldAccess, error) {
	rows, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("reading held access lists: %w", err)
	}
	defer rows.Close()
	var out []HeldAccess
	for rows.Next() {
		var h HeldAccess
		var raw []byte
		if err := rows.Scan(&h.Source, &h.Container, &h.Artifact, &raw, &h.Artifacts); err != nil {
			return nil, fmt.Errorf("reading held access lists: %w", err)
		}
		if err := json.Unmarshal(raw, &h.ACL); err != nil {
			return nil, fmt.Errorf("decoding a held access list: %w", err)
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading held access lists: %w", err)
	}
	return out, nil
}
