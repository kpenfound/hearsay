package connector

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
)

// AuthoritativeSource requires authoritative reads during collection.
type AuthoritativeSource interface {
	RequiresAuthority() bool
}

func authoritative(conn Connector) bool {
	c, ok := conn.(AuthoritativeSource)
	return ok && c.RequiresAuthority()
}

type sourceSinksKey struct{}

// SourceSink returns a source gate bound to the current admitted operation.
func SourceSink(ctx context.Context, source string) (Sink, bool) {
	all, _ := ctx.Value(sourceSinksKey{}).(map[string]Sink)
	sink, ok := all[source]
	return sink, ok
}

func (r *Runtime) sourceContext(ctx context.Context, sink Sink, factory AcceptanceFactory) (context.Context, map[string]*Gate) {
	all := make(map[string]Sink, len(r.conns))
	gates := make(map[string]*Gate, len(r.conns))
	for _, h := range r.conns {
		g := NewGate(sink, h.src.ID, h.conn.Describe(), NewAllowlist(h.src))
		g.resyncs = r.opts.Resyncs
		g.resyncAdmission = r.opts.ResyncAdmission
		if factory != nil {
			g.acceptance = factory(h.src.ID, "ingest.event", func(string, []byte) error { return nil })
		}
		all[h.src.ID], gates[h.src.ID] = g, g
	}
	return context.WithValue(ctx, sourceSinksKey{}, all), gates
}

// RunSources performs admitted authoritative collection and exposure/resync work.
// factory must durably accept and confirm each emitted event's replay before returning.
// The coordinator must require a nil result before admitting downstream stages.
func (r *Runtime) RunSources(ctx context.Context, factory AcceptanceFactory) error {
	r.sourceMu.Lock()
	defer r.sourceMu.Unlock()
	if r.opts.Windowed && factory == nil {
		return errors.New("admitted source work requires durable acceptance and confirmed replay")
	}
	ctx, gates := r.sourceContext(ctx, r.opts.Sink, factory)
	for _, h := range r.conns {
		gate := gates[h.src.ID]
		if authoritative(h.conn) {
			if cp, ok := h.conn.(CursorPoller); ok {
				sum := sha256.Sum256([]byte(h.src.ID))
				key := fmt.Sprintf("live-%x", sum[:16])
				state, err := r.opts.Cursors.Load(ctx, key)
				if err != nil {
					return err
				}
				next, err := cp.PollFrom(ctx, gate, state.Cursor)
				if err != nil {
					return fmt.Errorf("polling source %s: %w", h.src.ID, err)
				}
				if err := r.opts.Cursors.Save(ctx, key, BackfillState{Cursor: next}); err != nil {
					return err
				}
			} else if p, ok := h.conn.(Poller); ok {
				if err := p.Poll(ctx, gate); err != nil {
					return fmt.Errorf("polling source %s: %w", h.src.ID, err)
				}
			}
			if b, ok := h.conn.(Backfiller); ok && r.opts.Cursors != nil {
				if err := r.sourceBackfill(ctx, h, gate, b); err != nil {
					return err
				}
			}
		}
		rs, ok := h.conn.(Resyncer)
		if !ok || r.opts.Resyncs == nil {
			continue
		}
		admitted := &hosted{src: h.src, conn: h.conn, gate: gate}
		check := resyncCheck{read: r.opts.Exposure == nil}
		for {
			progress, idle, err := r.resyncPass(ctx, admitted, rs, &check)
			if err != nil {
				h.resyncFails.Add(1)
				return err
			}
			if idle || !progress {
				break
			}
		}
		h.resyncFails.Store(0)
	}
	return nil
}

func (r *Runtime) sourceBackfill(ctx context.Context, h *hosted, gate *Gate, b Backfiller) error {
	state, err := r.opts.Cursors.Load(ctx, h.src.ID)
	if err != nil {
		return err
	}
	version := ""
	if v, ok := b.(BackfillVersioner); ok {
		version = v.BackfillVersion()
	}
	if state.Done && version != "" && state.Cursor != Cursor(version) {
		state = BackfillState{}
	}
	if state.Done {
		return nil
	}
	res, err := b.Backfill(ctx, gate, state.Cursor)
	if err != nil {
		return fmt.Errorf("backfilling source %s: %w", h.src.ID, err)
	}
	if !res.Done && res.Events == 0 && res.Next == state.Cursor {
		return fmt.Errorf("backfilling source %s made no progress", h.src.ID)
	}
	next := BackfillState{Cursor: res.Next, Done: res.Done, Events: state.Events + int64(res.Events)}
	if res.Done {
		next.Cursor = state.Cursor
		if version != "" {
			next.Cursor = Cursor(version)
		}
	}
	if err := r.opts.Cursors.Save(ctx, h.src.ID, next); err != nil {
		return err
	}
	h.backfilled.Store(next.Events)
	h.backfillDone.Store(next.Done)
	return nil
}
