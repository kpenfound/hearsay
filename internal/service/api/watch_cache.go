package api

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/db"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/service"
	"github.com/kpenfound/hearsay/internal/service/distiller"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

const watchParticipant = "api-watches"
const watchNamespace = "watch_boundaries"
const watchEntries = 128
const watchBytes = 8 << 20
const watchHistory = 512
const watchWaiters = 128

// DefaultWatchRetention bounds how long an unused request remains eligible for refresh.
const DefaultWatchRetention = 30 * time.Minute

var errWatchChanged = errors.New("watch generation changed during observation")

type watchArgs struct {
	Scope  string      `json:"scope"`
	Filter WatchFilter `json:"filter"`
	After  string      `json:"after"`
}

type watchBoundary struct {
	Publication control.PublishGeneration
	Head        string
}

func (b watchBoundary) matches(pub control.PublishGeneration) bool {
	return b.Publication.Generation == pub.Generation && b.Publication.WindowID == pub.WindowID && b.Publication.Fence == pub.Fence
}

func (b watchBoundary) result(notes []Notification, from l0.Mark) Watched {
	age := int64(0)
	if !b.Publication.CompletedAt.IsZero() {
		age = max(0, int64(time.Since(b.Publication.CompletedAt).Seconds()))
	}
	return Watched{Notifications: notes, Cursor: encodeWatchCursor(from), Freshness: WatchFreshness{Generation: b.Publication.Generation, CompletedAt: b.Publication.CompletedAt, AgeSeconds: age}}
}

type watchBoundaries struct {
	Completed watchBoundary
	Prepared  watchBoundary
}

type watchNote struct {
	position l0.Cursor
	note     Notification
}

type watchEntry struct {
	key       string
	request   readRequest
	stamp     authorization.Stamp
	boundary  watchBoundary
	floor     l0.Cursor
	next      l0.Cursor
	notes     []watchNote
	caughtUp  bool
	bytes     int
	expiresAt time.Time
}

type watchBank struct {
	order *list.List
	items map[string]*list.Element
	bytes int
}

func newWatchBank() *watchBank {
	return &watchBank{order: list.New(), items: map[string]*list.Element{}}
}

func (b *watchBank) put(e watchEntry) {
	raw, _ := json.Marshal(e.request)
	e.bytes = len(raw) + len(e.key) + len(e.floor.String()) + len(e.next.String()) + 512
	for _, n := range e.notes {
		e.bytes += len(n.note.Event) + len(n.note.Document) + len(n.note.Source) + len(n.note.Kind) + 256
	}
	if old := b.items[e.key]; old != nil {
		b.remove(old)
	}
	if e.bytes > watchBytes {
		return
	}
	b.items[e.key] = b.order.PushFront(e)
	b.bytes += e.bytes
	for b.order.Len() > watchEntries || b.bytes > watchBytes {
		b.remove(b.order.Back())
	}
}

func (b *watchBank) remove(el *list.Element) {
	e := el.Value.(watchEntry)
	delete(b.items, e.key)
	b.bytes -= e.bytes
	b.order.Remove(el)
}

type watchCache struct {
	mu             sync.Mutex
	current        *watchBank
	prepared       *watchBank
	preparation    control.Assignment
	stamp          authorization.Stamp
	published      control.PublishGeneration
	redactionEpoch uint64
	waiters        int
	changed        chan struct{}
	hits, misses   uint64
	retention      time.Duration
}

func newWatchCache() *watchCache {
	return &watchCache{current: newWatchBank(), changed: make(chan struct{}), retention: DefaultWatchRetention}
}

// WithWatchRetention shortens the idle request retention limit before serving.
// Nonpositive durations and durations above DefaultWatchRetention select the default.
func (c *Calls) WithWatchRetention(idle time.Duration) {
	if idle <= 0 || idle > DefaultWatchRetention {
		idle = DefaultWatchRetention
	}
	c.watches.mu.Lock()
	c.watches.retention = idle
	c.watches.mu.Unlock()
}

func (w *watchCache) signal() {
	close(w.changed)
	w.changed = make(chan struct{})
}

func (w *watchCache) clear() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.current, w.prepared = newWatchBank(), nil
	w.signal()
}

func (w *watchCache) observe(stamp authorization.Stamp) {
	w.redactionEpoch = max(w.redactionEpoch, stamp.RedactionEpoch)
	for _, bank := range []*watchBank{w.current, w.prepared} {
		if bank == nil {
			continue
		}
		for _, el := range bank.items {
			e := el.Value.(watchEntry)
			if e.request.redactionEpoch < w.redactionEpoch || !time.Now().Before(e.expiresAt) {
				bank.remove(el)
			}
		}
	}
}

// WatchProjectionStatus reports this process's independent bounded watch retention.
type WatchProjectionStatus struct {
	Entries          int                       `json:"entries"`
	Bytes            int                       `json:"bytes"`
	PreparedEntries  int                       `json:"prepared_entries"`
	PreparedBytes    int                       `json:"prepared_bytes"`
	Waiters          int                       `json:"waiters"`
	EntryLimit       int                       `json:"entry_limit"`
	ByteLimit        int                       `json:"byte_limit"`
	HistoryLimit     int                       `json:"history_limit"`
	WaiterLimit      int                       `json:"waiter_limit"`
	RetentionSeconds int64                     `json:"retention_seconds"`
	Hits             uint64                    `json:"hits"`
	Misses           uint64                    `json:"misses"`
	Generation       control.PublishGeneration `json:"generation"`
}

// WatchProjectionStatus reads local watch accounting without IO.
func (c *Calls) WatchProjectionStatus() WatchProjectionStatus {
	w := c.watches
	w.mu.Lock()
	defer w.mu.Unlock()
	s := WatchProjectionStatus{Entries: w.current.order.Len(), Bytes: w.current.bytes, Waiters: w.waiters, EntryLimit: watchEntries, ByteLimit: watchBytes, HistoryLimit: watchHistory, WaiterLimit: watchWaiters, Hits: w.hits, Misses: w.misses, Generation: w.published}
	s.RetentionSeconds = int64(w.retention / time.Second)
	if w.prepared != nil {
		s.PreparedEntries, s.PreparedBytes = w.prepared.order.Len(), w.prepared.bytes
	}
	return s
}

// EnableWatchProjections registers completed-window preparation before serving.
func (c *Calls) EnableWatchProjections(ctx context.Context) error {
	if c.security == nil {
		return errAuthority
	}
	return control.Register(ctx, c.security.Backend, control.Participant{Name: watchParticipant, Stage: control.Projection})
}

// RunWatchProjections owns admitted preparation and private generation/invalidation subscriptions.
func (c *Calls) RunWatchProjections(ctx context.Context) error {
	if c.security == nil {
		return errAuthority
	}
	defer c.watches.clear()
	return service.RunAll(ctx, map[string]service.RunFunc{
		"watch preparation": func(ctx context.Context) error {
			return control.RunParticipant(ctx, c.security.Backend, watchParticipant, []control.Stage{control.Projection}, service.ObserveStage(ctx, c.prepareWatches))
		},
		"watch generations":   c.waitWatchGenerations,
		"watch authorization": c.invalidateWatches,
	})
}

func (c *Calls) waitWatchGenerations(ctx context.Context) error {
	var after uint64
	for ctx.Err() == nil {
		pub, err := control.Wait[control.PublishGeneration](ctx, c.security.Backend, control.Generations, control.Current, after)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("waiting for watch generation: %w", err)
		}
		after = pub.Version
		w := c.watches
		w.mu.Lock()
		w.signal()
		w.mu.Unlock()
	}
	return nil
}

func (c *Calls) invalidateWatches(ctx context.Context) error {
	var stamp authorization.Stamp
	for ctx.Err() == nil {
		next, err := c.security.Wait(ctx, stamp)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("waiting for watch authorization: %w", err)
		}
		stamp = next
		w := c.watches
		w.mu.Lock()
		w.observe(stamp)
		w.signal()
		w.mu.Unlock()
	}
	return nil
}

func (c *Calls) watchGeneration(ctx context.Context, stamp authorization.Stamp) (watchBoundary, error) {
	pub, err := control.Read[control.PublishGeneration](ctx, c.security.Backend, control.Generations, control.Current)
	if err != nil {
		return watchBoundary{}, err
	}
	state, err := control.Read[watchBoundaries](ctx, c.security.Backend, watchNamespace, control.Current)
	if err != nil {
		return watchBoundary{}, err
	}
	boundary := state.Value.Completed
	if state.Value.Prepared.matches(pub.Value) {
		boundary = state.Value.Prepared
	}
	if pub.Value.Generation == 0 {
		boundary = watchBoundary{}
	} else if !boundary.matches(pub.Value) {
		return watchBoundary{}, errAuthority
	}
	boundary.Publication = pub.Value
	w := c.watches
	w.mu.Lock()
	defer w.mu.Unlock()
	if pub.Value.Generation < w.published.Generation {
		return watchBoundary{}, errWatchChanged
	}
	w.observe(stamp)
	if stamp.RedactionEpoch < w.redactionEpoch {
		return watchBoundary{}, errAuthority
	}
	if w.published != pub.Value {
		if w.prepared != nil && w.stamp == stamp && w.preparation.Generation == pub.Value.Generation && w.preparation.WindowID == pub.Value.WindowID && w.preparation.Fence == pub.Value.Fence {
			w.current = w.prepared
		}
		w.prepared = nil
		w.published = pub.Value
		w.signal()
	}
	return boundary, nil
}

func (c *Calls) callWatch(ctx context.Context, caller Caller, raw []byte, stamp authorization.Stamp) ([]byte, error) {
	ctx, stop := c.security.Observe(ctx, stamp)
	defer stop()
	result, err := c.localWatch(ctx, caller, raw, stamp)
	if errors.Is(context.Cause(ctx), authorization.ErrUnsafe) {
		return nil, errAuthority
	}
	if ctx.Err() != nil {
		return nil, errCancelled
	}
	if err != nil {
		var refusal *Error
		if errors.As(err, &refusal) {
			return nil, refusal
		}
		telemetry.Logger(ctx).ErrorContext(ctx, "watch failed", "error", err)
		return nil, errInternal
	}
	current, err := c.security.Snapshot(ctx)
	if err != nil || current != stamp {
		return nil, errAuthority
	}
	body, err := json.Marshal(result)
	if err != nil {
		return nil, errInternal
	}
	return body, nil
}

func (c *Calls) localWatch(ctx context.Context, caller Caller, raw []byte, stamp authorization.Stamp) (Watched, error) {
	if err := c.mayWatch(caller); err != nil {
		return Watched{}, err
	}
	var args watchArgs
	if err := decode(raw, &args); err != nil {
		return Watched{}, err
	}
	if err := required("scope", args.Scope); err != nil {
		return Watched{}, err
	}
	var from l0.Mark
	var err error
	fromNow := args.After == ""
	if args.After != "" {
		from, err = decodeWatchCursor(args.After)
		if err != nil {
			return Watched{}, fail(http.StatusBadRequest, "after is not a cursor a watch returned")
		}
	}
	slices.Sort(args.Filter.Kinds)
	args.Filter.Kinds = slices.Compact(args.Filter.Kinds)
	slices.Sort(args.Filter.Sources)
	args.Filter.Sources = slices.Compact(args.Filter.Sources)
	if len(args.Filter.Kinds) == 0 {
		args.Filter.Kinds = nil
	}
	if len(args.Filter.Sources) == 0 {
		args.Filter.Sources = nil
	}
	args.After = ""
	normalized, err := json.Marshal(args)
	if err != nil {
		return Watched{}, err
	}
	request, key, err := normalizeRead(caller, "watch", normalized)
	if err != nil {
		return Watched{}, err
	}
	request.redactionEpoch = stamp.RedactionEpoch
	w := c.watches
	w.mu.Lock()
	if w.waiters == watchWaiters {
		w.mu.Unlock()
		return Watched{}, fail(http.StatusServiceUnavailable, "watch capacity is exhausted")
	}
	w.waiters++
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.waiters--
		w.mu.Unlock()
	}()
	if len(raw) > MaxRequest {
		return Watched{}, fail(http.StatusRequestEntityTooLarge, "the request body is over %d bytes", MaxRequest)
	}
	if fromNow {
		from, err = c.events.Now(db.WithWake(ctx, db.WatchCatchUp))
		if err != nil {
			return Watched{}, err
		}
	}
	timer := time.NewTimer(c.watchWait)
	defer timer.Stop()
	for {
		w.mu.Lock()
		changed := w.changed
		w.mu.Unlock()
		boundary, err := c.watchGeneration(ctx, stamp)
		if errors.Is(err, errWatchChanged) {
			continue
		}
		if err != nil {
			return Watched{}, errAuthority
		}
		select {
		case <-ctx.Done():
			return Watched{}, errCancelled
		case <-c.stopping:
			return boundary.result([]Notification{}, from), nil
		default:
		}
		w.mu.Lock()
		var entry watchEntry
		if el := w.current.items[key]; el != nil {
			entry = el.Value.(watchEntry)
			w.current.order.MoveToFront(el)
		}
		hit := entry.key != "" && entry.stamp == stamp && entry.boundary.Head == boundary.Head && entry.boundary.matches(boundary.Publication) && from.From.Compare(entry.floor) >= 0 && from.From.Compare(entry.next) <= 0 && (entry.caughtUp || from.From.Compare(entry.next) < 0)
		if hit {
			w.hits++
			entry.expiresAt = time.Now().Add(w.retention)
			w.current.items[key].Value = entry
		} else {
			w.misses++
		}
		w.mu.Unlock()
		if !hit {
			entry, err = c.catchUpWatch(db.WithWake(ctx, db.WatchCatchUp), request, key, from, boundary, stamp, MaxNotifications)
			if err != nil {
				return Watched{}, err
			}
			if err := c.retainWatch(ctx, entry, stamp); err != nil {
				return Watched{}, err
			}
		}
		notes := []Notification{}
		next := from
		for _, n := range entry.notes {
			if n.position.Compare(from.From) <= 0 || from.Committed(n.position) {
				continue
			}
			notes = append(notes, n.note)
			next = next.Past(n.position)
			if len(notes) == MaxNotifications {
				break
			}
		}
		if len(notes) < MaxNotifications && entry.next.Compare(next.From) > 0 {
			next = next.Past(entry.next)
		}
		from = next
		if len(notes) > 0 {
			return boundary.result(notes, from), nil
		}
		if !entry.caughtUp {
			continue
		}
		select {
		case <-ctx.Done():
			return Watched{}, errCancelled
		case <-c.stopping:
			return boundary.result(notes, from), nil
		case <-timer.C:
			return boundary.result(notes, from), nil
		case <-changed:
		}
	}
}

func (c *Calls) catchUpWatch(ctx context.Context, request readRequest, key string, from l0.Mark, boundary watchBoundary, stamp authorization.Stamp, limit int) (watchEntry, error) {
	reader, err := c.readerFor(ctx, request.Caller)
	if err != nil {
		return watchEntry{}, err
	}
	if request.Caller.Session != "" {
		if _, err := c.sessionSource(ctx, request.Caller, reader, request.Caller.Session, ""); err != nil {
			return watchEntry{}, err
		}
	}
	var args watchArgs
	if err := decode(request.Args, &args); err != nil {
		return watchEntry{}, err
	}
	hidden, err := c.graph.HiddenWorkEntities(ctx, reader)
	if err != nil {
		return watchEntry{}, err
	}
	covered, err := c.graph.Descendants(ctx, []string{args.Scope})
	if err != nil {
		return watchEntry{}, fmt.Errorf("reading watch scope: %w", err)
	}
	on := map[string]bool{}
	for _, id := range covered {
		if !hidden.Hidden(args.Scope) && !hidden.Hidden(id) && reader.InReach([]string{id}) {
			on[id] = true
		}
	}
	entry := watchEntry{key: key, request: request, stamp: stamp, boundary: boundary, floor: from.From, next: from.From}
	upper, err := l0.ParseCursor(boundary.Head)
	if err != nil {
		return watchEntry{}, err
	}
	for {
		changes, err := c.events.Changes(ctx, entry.next, l0.Filter{}, l0.MaxLimit)
		if err != nil {
			return watchEntry{}, err
		}
		ids := []string{}
		for _, change := range changes {
			if change.Cursor.Compare(upper) <= 0 {
				ids = append(ids, change.Event.ID)
			}
		}
		holders, err := c.docs.Holders(ctx, ids)
		if err != nil {
			return watchEntry{}, err
		}
		for _, change := range changes {
			if change.Cursor.Compare(upper) > 0 {
				entry.caughtUp = true
				return entry, nil
			}
			entry.next = change.Cursor
			ev := change.Event
			if !c.mayNotify(reader, args.Filter, ev) {
				continue
			}
			_, candidate, err := distiller.TargetOf(ctx, ev, c.events)
			if err != nil {
				return watchEntry{}, err
			}
			if doc, ok := onScope(reader, on, holders[ev.ID]); ok && candidate {
				entry.notes = append(entry.notes, watchNote{position: change.Cursor, note: Notification{Event: ev.ID, Kind: ev.Kind, Source: ev.Source, Time: ev.Time, Document: doc}})
				if limit == MaxNotifications && len(entry.notes) == limit {
					return entry, nil
				}
				if len(entry.notes) > limit {
					entry.floor = entry.notes[0].position
					entry.notes = slices.Clone(entry.notes[1:])
				}
			}
		}
		if len(changes) < l0.MaxLimit || entry.next.Compare(upper) >= 0 {
			entry.caughtUp = true
			return entry, nil
		}
	}
}
