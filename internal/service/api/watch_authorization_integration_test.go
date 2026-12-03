//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/service/api"
)

type interruptedWatchDB struct {
	api.DB
	at      string
	started chan struct{}
	once    sync.Once
}

func (d *interruptedWatchDB) wait(ctx context.Context, at string) {
	if d.at == at {
		d.once.Do(func() {
			close(d.started)
			<-ctx.Done()
		})
	}
}

func (d *interruptedWatchDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	d.wait(ctx, "reader")
	return d.DB.Query(ctx, sql, args...)
}

func (d *interruptedWatchDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	d.wait(ctx, "watch")
	return d.DB.QueryRow(ctx, sql, args...)
}

func TestWatchRevocationReturnsUnavailableDuringDatabaseRead(t *testing.T) {
	for _, at := range []string{"reader", "watch"} {
		t.Run(at, func(t *testing.T) {
			world := newWorld(t)
			backend := controltest.Open(t)
			q := &interruptedWatchDB{DB: world.pool, at: at, started: make(chan struct{})}
			calls, err := api.NewCalls(q, repo(world.src), nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := calls.WithAuthorization(t.Context(), backend); err != nil {
				t.Fatal(err)
			}
			digest, err := repo(world.src).SecurityDigest()
			if err != nil {
				t.Fatal(err)
			}
			safety := authorization.Authority{Backend: backend, Digest: digest}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan struct{})
			var watchErr error
			args, err := json.Marshal(map[string]string{"scope": world.scope})
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				_, watchErr = calls.Call(ctx, kyle, "watch", args)
				close(done)
			}()
			defer func() {
				cancel()
				<-done
			}()
			select {
			case <-q.started:
			case <-ctx.Done():
				t.Fatal("watch did not start its database read")
			}
			if _, err := safety.Begin(ctx, "privatize", world.src, authorization.Resync); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
				var refusal *api.Error
				if !errors.As(watchErr, &refusal) || refusal.Status != http.StatusServiceUnavailable {
					t.Fatalf("revoked watch = %v, want authorization unavailable", watchErr)
				}
			case <-ctx.Done():
				t.Fatal("revoked watch did not finish")
			}
		})
	}
}
