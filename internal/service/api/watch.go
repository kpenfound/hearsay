package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
	"github.com/kpenfound/hearsay/internal/principal"
)

const (
	// DefaultWatchWait is how long a watch that finds nothing waits for a
	// notification before it returns an empty list: long enough that a
	// consumer is not polling, short enough for the proxies between it and
	// Hearsay to leave the request alone.
	DefaultWatchWait = 25 * time.Second
	// DefaultWatchPoll is retained for callers configuring WithWatch.
	DefaultWatchPoll = time.Second
	// MaxNotifications is the most one watch returns. The cursor it returns is
	// where the next one picks up.
	MaxNotifications = 100
)

// WithWatch sets the local notification wait. The poll argument is ignored;
// waiting watches use private generation subscriptions.
func (c *Calls) WithWatch(wait, poll time.Duration) {
	if wait <= 0 {
		wait = DefaultWatchWait
	}
	c.watchWait = wait
}

func (c *Calls) stopWatches() { c.stopOnce.Do(func() { close(c.stopping) }) }

// Notification is one event `watch` delivers: the handles to it and to the
// document it is in, and no content. The consumer follows the handles with
// get_l0 and get_l1.
type Notification struct {
	Event    string         `json:"event"`
	Kind     connector.Kind `json:"kind"`
	Source   string         `json:"source"`
	Time     time.Time      `json:"time"`
	Document string         `json:"document"`
}

// Watched is what `watch` returns: the notifications after the cursor it was
// given, oldest first, and the cursor to pass next.
type Watched struct {
	Notifications []Notification `json:"notifications"`
	Cursor        string         `json:"cursor"`
	Freshness     WatchFreshness `json:"freshness"`
}

// WatchFreshness identifies the completed generation supplying notifications.
// AgeSeconds is zero when no generation has completed.
type WatchFreshness struct {
	Generation  uint64    `json:"generation"`
	CompletedAt time.Time `json:"completed_at"`
	AgeSeconds  int64     `json:"age_seconds"`
}

// WatchFilter narrows a watch to some event kinds and sources. An empty list
// is every kind or every source. A kind matches an event of that kind, or an
// extension kind that declares it as its base kind.
type WatchFilter struct {
	Kinds   []string `json:"kinds"`
	Sources []string `json:"sources"`
}

func (f WatchFilter) matches(ev connector.Event) bool {
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, string(ev.Kind)) &&
		(ev.Payload.BaseKind == "" || !slices.Contains(f.Kinds, string(ev.Payload.BaseKind))) {
		return false
	}
	return len(f.Sources) == 0 || slices.Contains(f.Sources, ev.Source)
}

const watchCursorVersion = "w1:"

func encodeWatchCursor(m l0.Mark) string {
	return base64.RawURLEncoding.EncodeToString([]byte(watchCursorVersion + m.String()))
}

func decodeWatchCursor(s string) (l0.Mark, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return l0.Mark{}, err
	}
	position, ok := strings.CutPrefix(string(raw), watchCursorVersion)
	if !ok {
		return l0.Mark{}, errors.New("not a watch cursor")
	}
	return l0.ParseMark(position)
}

func watch(ctx context.Context, c *Calls, caller Caller, _ l1.Reader, raw json.RawMessage) (any, error) {
	marker, ok := ctx.Value(responseKey{}).(*responseStamp)
	if !ok {
		return nil, errAuthority
	}
	return c.localWatch(ctx, caller, raw, marker.stamp)
}

var errCancelled = &Error{Status: http.StatusServiceUnavailable, Message: "the watch was cancelled"}

func (c *Calls) mayNotify(reader l1.Reader, filter WatchFilter, ev connector.Event) bool {
	switch {
	case ev.Source == AuditSource:
		return false
	case !filter.matches(ev):
		return false
	}
	return reader.Allows(ev.ACL)
}

func onScope(reader l1.Reader, on map[string]bool, held []l1.Holder) (string, bool) {
	for _, h := range held {
		if reader.Allows(h.ACL) && slices.ContainsFunc(h.Scope, func(id string) bool { return on[id] }) {
			return h.ID, true
		}
	}
	return "", false
}

func (c *Calls) mayWatch(caller Caller) error {
	if caller.Agent == "" {
		return nil
	}
	agent, ok := c.resolver.Principal(caller.Agent)
	if !ok || !agent.Class.Rights().Write.Has(principal.WriteSubscribe) {
		return fail(http.StatusForbidden, "agent %q is of class %q, which may not watch", caller.Agent, agent.Class)
	}
	return nil
}
