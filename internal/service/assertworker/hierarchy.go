package assertworker

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l2"
	"github.com/kpenfound/hearsay/internal/queue"
)

// HierarchyConsumer is the name the worker reads the L0 change feed under for
// the tracker and work hierarchy. One name for every replica, as the distiller's.
const HierarchyConsumer = "assert-worker:hierarchy"

// The follower's defaults.
const (
	DefaultFollowBatch = 200
)

// Placements is where the trackers configured scopes map put their items now,
// as L0 holds them: every issue whose current revision is `part_of` another,
// in every tracker a scope maps ([l2.PlacementOf]). It is what seeding merges
// as the tracker's hierarchy, alongside every work source's current projects
// and workstreams.
func Placements(ctx context.Context, pool *pgxpool.Pool, repo config.Repo) ([]l2.Placement, error) {
	events := l0.New(pool)
	var trackers []config.SourceRef
	for _, s := range repo.Scopes {
		if s.Tracker.Source != "" && !slices.Contains(trackers, s.Tracker) {
			trackers = append(trackers, s.Tracker)
		}
	}
	var out []l2.Placement
	for _, t := range trackers {
		placed, err := events.Placed(ctx, t.Source, t.Project)
		if err != nil {
			return nil, err
		}
		for _, ev := range placed {
			if p, ok := l2.PlacementOf(repo, ev); ok {
				out = append(out, p)
			}
		}
	}
	for _, src := range repo.Sources {
		if src.Type != "work" {
			continue
		}
		current, err := events.CurrentArtifacts(ctx, src.ID)
		if err != nil {
			return nil, err
		}
		for _, ev := range current {
			if p, ok := l2.WorkPlacementOf(ev); ok {
				out = append(out, p)
			}
		}
	}
	return out, nil
}

// Follower applies admitted L0 tracker and work changes to the L2 hierarchy
// without a model call. Each batch uses the current source revisions.
type Follower struct {
	pool  *pgxpool.Pool
	repo  config.Repo
	batch int
}

// NewFollower builds the feed reader. A zero batch uses the default.
func NewFollower(pool *pgxpool.Pool, repo config.Repo, batch int) *Follower {
	if batch <= 0 {
		batch = DefaultFollowBatch
	}
	return &Follower{pool: pool, repo: repo, batch: l0.Limit(batch)}
}

// Once reads one batch of the feed, places what it changed, and returns how
// many events it read. The placements and the new cursor are one transaction,
// so a batch is placed once or read again.
//
// An item is placed from its current revision, not from the event that
// changed it: a revision that arrives late, or a tombstone, says nothing about
// where the item is now. An item with no current revision is placed nowhere.
func (f *Follower) Once(ctx context.Context) (int, error) {
	if err := control.Check(ctx); err != nil {
		return 0, err
	}
	from, err := l0.NewCursors(f.pool).Load(ctx, HierarchyConsumer)
	if err != nil {
		return 0, err
	}
	changes, err := l0.New(f.pool).Changes(ctx, from, l0.Filter{}, f.batch)
	if err != nil {
		return 0, err
	}
	if len(changes) == 0 {
		return 0, nil
	}
	err = queue.InJobTransaction(ctx, f.pool, func(tx pgx.Tx) error {
		events, graph := l0.New(tx), l2.New(tx)
		configured := l2.Configured(f.repo)
		seen := map[[2]string]bool{}
		for _, change := range changes {
			ev := change.Event
			artifact := ev.Payload.Artifact
			switch {
			case ev.Kind == connector.KindTombstone || ev.Payload.BaseKind == connector.KindTombstone:
				artifact = ev.Payload.Target
			case ev.Kind != connector.KindIssue && ev.Payload.BaseKind != connector.KindIssue:
				continue
			}
			if src, ok := f.repo.Source(ev.Source); ok && src.Type == "work" {
				if seen[[2]string{ev.Source, artifact}] {
					continue
				}
				seen[[2]string{ev.Source, artifact}] = true
				current, found, err := events.CurrentArtifact(ctx, ev.Source, artifact)
				if err != nil {
					return err
				}
				if found {
					if p, ok := l2.WorkPlacementOf(current); ok {
						if err := graph.Place(ctx, configured, p); err != nil {
							return err
						}
					}
				} else if err := graph.RemoveSourceEntity(ctx, "work:"+ev.Source+":"+artifact); err != nil {
					return err
				}
				continue
			}
			item, ok := l2.TrackerItem(f.repo, ev.Source, artifact)
			if !ok || seen[[2]string{ev.Source, artifact}] {
				continue
			}
			seen[[2]string{ev.Source, artifact}] = true
			placement := l2.Placement{Item: item}
			current, found, err := events.CurrentArtifact(ctx, ev.Source, artifact)
			if err != nil {
				return err
			}
			if found {
				if p, ok := l2.PlacementOf(f.repo, current); ok {
					placement = p
				}
			}
			if err := graph.Place(ctx, configured, placement); err != nil {
				return err
			}
		}
		if _, err := l0.NewCursors(tx).Save(ctx, HierarchyConsumer, changes[len(changes)-1].Cursor); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("following the tracker hierarchy: %w", err)
	}
	return len(changes), nil
}
