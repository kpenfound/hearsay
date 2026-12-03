package authorization

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

// Releases retains the known completions a separated client could not report to the
// owner. A failed or unanswered report never makes a reservation expire: the process
// that knows its work ended reports it again when the owner is reachable.
type Releases struct {
	mu   sync.Mutex
	owed map[string]struct{}
	wake chan struct{}
}

// NewReleases creates an empty set for one process.
func NewReleases() *Releases {
	return &Releases{owed: map[string]struct{}{}, wake: make(chan struct{}, 1)}
}

func (r *Releases) owe(id string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.owed[id] = struct{}{}
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Releases) settle(ids []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		delete(r.owed, id)
	}
}

func (r *Releases) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.owed))
	for id := range r.owed {
		out = append(out, id)
	}
	return out
}

// Run reports owed completions until cancellation, retrying while the owner is
// unavailable. It waits without polling when nothing is owed. After cancellation it
// reports once more within a bounded interval.
func (r *Releases) Run(ctx context.Context, a Authority) {
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = r.report(last, a)
			cancel()
			return
		case <-r.wake:
		}
		for r.report(ctx, a) != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
}

func (r *Releases) report(ctx context.Context, a Authority) error {
	ids := r.ids()
	for len(ids) != 0 {
		s, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		for _, id := range ids {
			delete(s.Active, id)
		}
		err = a.save(ctx, version, s, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		if err != nil {
			return err
		}
		r.settle(ids)
		ids = r.ids()
	}
	return nil
}
