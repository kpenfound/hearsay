package authorization

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/internal/inbox"
)

const (
	combinedWrites  = 64
	combinedBytes   = 256 << 10
	combinedTimeout = 10 * time.Second
)

// Writes combines one process's concurrent reservations, releases and audit appends
// into shared local transactions, so a burst of reads neither contends with itself nor
// syncs storage once per read. Each combined write keeps its own admission check
// against the state its transaction commits; a refused one changes nothing.
type Writes struct {
	mu      sync.Mutex
	queue   []*write
	leading bool
}

// NewWrites creates an empty combiner for one process.
func NewWrites() *Writes { return &Writes{} }

type write struct {
	apply   func(*state) error
	audit   *inbox.AppendRequest
	receipt inbox.Receipt
	err     error
	turn    chan bool
}

func (a Authority) write(ctx context.Context, op *write) error {
	w := a.Writes
	if w == nil {
		a.combine(ctx, []*write{op})
		return op.err
	}
	op.turn = make(chan bool, 1)
	w.mu.Lock()
	w.queue = append(w.queue, op)
	lead := !w.leading
	w.leading = true
	w.mu.Unlock()
	if !lead {
		select {
		case lead = <-op.turn:
		case <-ctx.Done():
			w.mu.Lock()
			select {
			case lead = <-op.turn:
				w.mu.Unlock()
			default:
				if i := slices.Index(w.queue, op); i >= 0 {
					w.queue = slices.Delete(w.queue, i, i+1)
					w.mu.Unlock()
					return ctx.Err()
				}
				w.mu.Unlock()
				lead = <-op.turn
			}
		}
		if !lead {
			return op.err
		}
	}
	batch := w.take()
	run, cancel := ctx, context.CancelFunc(func() {})
	if len(batch) > 1 {
		run, cancel = context.WithTimeout(context.WithoutCancel(ctx), combinedTimeout)
	}
	a.combine(run, batch)
	cancel()
	for _, other := range batch {
		if other != op {
			other.turn <- false
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queue) == 0 {
		w.leading = false
	} else {
		w.queue[0].turn <- true
	}
	return op.err
}

func (w *Writes) take() []*write {
	w.mu.Lock()
	defer w.mu.Unlock()
	size, n := 0, 0
	for n < len(w.queue) && n < combinedWrites {
		if audit := w.queue[n].audit; audit != nil {
			size += len(audit.Payload)
		}
		if n > 0 && size > combinedBytes {
			break
		}
		n++
	}
	batch := slices.Clone(w.queue[:n])
	w.queue = slices.Delete(w.queue, 0, n)
	return batch
}

func (a Authority) combine(ctx context.Context, batch []*write) {
	fail := func(ops []*write, err error) {
		for _, op := range ops {
			op.err = err
		}
	}
	for {
		s, version, err := a.load(ctx)
		if err != nil {
			fail(batch, err)
			return
		}
		before, err := json.Marshal(s)
		if err != nil {
			fail(batch, fmt.Errorf("encoding authorization: %w", err))
			return
		}
		var request inbox.Batch
		admitted := make([]*write, 0, len(batch))
		for _, op := range batch {
			if op.err = op.apply(&s); op.err != nil {
				continue
			}
			admitted = append(admitted, op)
			if op.audit != nil {
				request.Appends = append(request.Appends, *op.audit)
			}
		}
		if len(admitted) == 0 {
			return
		}
		after, err := json.Marshal(s)
		if err != nil {
			fail(admitted, fmt.Errorf("encoding authorization: %w", err))
			return
		}
		head := inbox.Change{Namespace: namespace, Key: key, Expected: version, Data: after}
		if string(before) == string(after) {
			if len(request.Appends) == 0 {
				return
			}
			head.Data, head.CheckOnly = nil, true
		}
		request.Changes = []inbox.Change{head}
		result, err := a.Backend.Accept(ctx, request)
		switch {
		case err == nil:
			i := 0
			for _, op := range admitted {
				if op.audit != nil {
					op.receipt = result.Receipts[i]
					i++
				}
			}
			return
		case errors.Is(err, inbox.ErrConflict):
			current, loadErr := a.Backend.LoadState(ctx, namespace, key)
			if loadErr != nil {
				fail(admitted, fmt.Errorf("loading authorization: %w", loadErr))
				return
			}
			if current.Version != version {
				continue
			}
		case !errors.Is(err, inbox.ErrCapacity) && !errors.Is(err, inbox.ErrExpired) && !errors.Is(err, inbox.ErrInvalid):
			fail(admitted, fmt.Errorf("saving authorization: %w", err))
			return
		}
		if len(admitted) == 1 {
			fail(admitted, fmt.Errorf("saving authorization: %w", err))
			return
		}
		for _, op := range admitted {
			a.combine(ctx, []*write{op})
		}
		return
	}
}
