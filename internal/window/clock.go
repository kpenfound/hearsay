package window

import (
	"context"
	"time"
)

// Cadence is the common UTC processing interval.
const Cadence = 15 * time.Minute

// Clock supplies scheduling time without changing the production cadence.
type Clock interface {
	Now() time.Time
	Wait(context.Context, time.Time) error
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

func (wallClock) Wait(ctx context.Context, until time.Time) error {
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextBoundary(now time.Time) time.Time {
	return now.UTC().Truncate(Cadence).Add(Cadence)
}
