// Package reconfigure moves retained durable state to another configuration while
// every service is stopped.
package reconfigure

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service/connectors"
	"github.com/kpenfound/hearsay/internal/window"
)

// ErrUnsettled means the next configuration could not settle retained source work.
var ErrUnsettled = errors.New("retained source work needs the previous configuration")

// Request is one offline transition. Previous must be the configuration the storage
// is bound to; Next may be the same one, which recovers abandoned reservations.
type Request struct {
	Previous, Next config.Repo
	// Sources selects what the restarted connectors process hosts from Next, as its
	// own source selection does. Empty hosts every configured source.
	Sources []string
	// Storage locates the retained inbox. Its ConfigDigest is ignored.
	Storage inbox.Options
	// Barrier excludes outstanding authoritative commits while the move commits.
	Barrier inbox.CommitBarrier
}

// Result reports the move without source or content details.
type Result struct {
	From string `json:"from"`
	To   string `json:"to"`
	// Applied is false when storage was already bound to the next configuration.
	Applied bool `json:"applied"`
	// Released counts reservations abandoned by stopped processes.
	Released int `json:"released"`
	// Pending counts accepted records retained for the next window.
	Pending int `json:"pending"`
}

// Apply validates, then commits the whole transition in one local transaction under
// exclusive storage and the commit barrier. A refusal or interruption before that
// commit leaves storage bound to Previous; a repeated call after it changes nothing.
func Apply(ctx context.Context, r Request) (result Result, err error) {
	from, err := r.Previous.SecurityDigest()
	if err != nil {
		return Result{}, err
	}
	to, err := r.Next.SecurityDigest()
	if err != nil {
		return Result{}, err
	}
	if r.Barrier == nil {
		return Result{}, inbox.ErrRecovery
	}
	result = Result{From: from, To: to}
	store, err := open(ctx, r.Storage, from)
	if errors.Is(err, inbox.ErrConflict) && from != to {
		moved, reopenErr := open(ctx, r.Storage, to)
		if reopenErr != nil {
			return Result{}, errors.Join(err, reopenErr)
		}
		return result, moved.Close()
	}
	if err != nil {
		return Result{}, err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	store.SetCommitBarrier(r.Barrier)

	selected, err := connectors.Select(r.Next.Sources, r.Sources)
	if err != nil {
		return Result{}, err
	}
	result.Pending, err = settled(ctx, store, r.Previous, r.Next, selected)
	if err != nil {
		return Result{}, err
	}
	before, err := authorization.ReadObligations(ctx, store)
	if err != nil {
		return Result{}, err
	}
	result.Released = before.Reservations
	sources := append(sourceIDs(r.Previous.Sources), sourceIDs(r.Next.Sources)...)
	slices.Sort(sources)
	changes, err := authorization.Transition{From: from, To: to, Sources: slices.Compact(sources)}.Changes(ctx, store)
	if err != nil {
		return Result{}, err
	}
	next := connectors.SourcesParticipant(sourceIDs(selected))
	rewound, err := window.Rewind(ctx, store, func(p control.Participant) control.Participant {
		if p.Stage == control.Sources {
			p.Name = next
		}
		return p
	})
	if err != nil {
		return Result{}, err
	}
	changes = append(changes, rewound...)
	if len(changes) == 0 {
		marker, err := control.Read[string](ctx, store, "reconfigure", control.Current)
		if err != nil {
			return Result{}, err
		}
		change, err := control.Change("reconfigure", control.Current, marker.Version, to)
		if err != nil {
			return Result{}, err
		}
		changes = append(changes, change)
	}
	if err := store.Rebind(ctx, to, inbox.Batch{Changes: changes}); err != nil {
		return Result{}, err
	}
	result.Applied = true
	return result, nil
}

func open(ctx context.Context, opts inbox.Options, digest string) (*inbox.Store, error) {
	opts.ConfigDigest = digest
	return inbox.OpenRetained(ctx, opts)
}

func sourceIDs(sources []connector.SourceConfig) []string {
	out := make([]string, 0, len(sources))
	for _, source := range sources {
		out = append(out, source.ID)
	}
	return out
}

func settled(ctx context.Context, store *inbox.Store, previous, next config.Repo, selected []connector.SourceConfig) (int, error) {
	hosted := func(id string) bool {
		i := slices.IndexFunc(selected, func(s connector.SourceConfig) bool { return s.ID == id })
		before, known := previous.Source(id)
		return i >= 0 && (!known || before.Type == selected[i].Type)
	}
	allow := next.Allowlist()
	stats, err := store.Stats(ctx)
	if err != nil {
		return 0, err
	}
	var after uint64
	for {
		records, err := store.PendingThrough(ctx, stats.Sequence, after, 128)
		if err != nil {
			return 0, err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if !strings.HasPrefix(record.Kind, "ingest.") {
				continue
			}
			env, err := ingress.Decode(record)
			if err != nil {
				return 0, err
			}
			if !hosted(env.Source) {
				return 0, fmt.Errorf("source %q has accepted records awaiting processing: %w", env.Source, ErrUnsettled)
			}
		}
	}
	scopes, err := authorization.RetainedScopes(ctx, store)
	if err != nil {
		return 0, err
	}
	for _, source := range previous.Sources {
		owed, err := connector.LocalResyncs{Backend: store}.Resyncs(ctx, source.ID)
		if err != nil {
			return 0, err
		}
		for _, resync := range owed {
			if resync.Owed {
				scopes = append(scopes, source.ID+"/"+resync.Container)
			}
		}
	}
	for _, scope := range scopes {
		source, container, scoped := strings.Cut(scope, "/")
		if !hosted(source) || (scoped && !allow.Allows(source, container)) {
			return 0, fmt.Errorf("source %q has an unsettled security obligation: %w", source, ErrUnsettled)
		}
	}
	return stats.Pending, nil
}
