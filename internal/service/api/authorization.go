package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// WithAuthorization requires trusted authorization for every protected call and transmission.
// Direct embedders must hold Deliver's reservation through their actual response delivery.
func (c *Calls) WithAuthorization(ctx context.Context, backend inbox.Backend) error {
	digest, err := c.repo.SecurityDigest()
	if err != nil {
		return err
	}
	authorityValue := authorization.Authority{Backend: backend, Digest: digest}.WithSources(c.repo.Sources)
	authorityValue.Releases = authorization.NewReleases()
	authorityValue.Writes = authorization.NewWrites()
	authority := &authorityValue
	c.security = authority
	if err := authority.Initialize(ctx); err != nil {
		return err
	}
	return nil
}

type responseStamp struct {
	stamp authorization.Stamp
}

type responseKey struct{}

var errDelivery = errors.New("response delivery has started")

var errAuthority = &Error{Status: http.StatusServiceUnavailable, Message: "current authorization is unavailable"}

// Deliver binds evaluation and actual transport delivery to one current authorization epoch.
// A waiting watch holds no reservation; superseded results are discarded before transmission.
func (c *Calls) Deliver(ctx context.Context, caller Caller, name string, args []byte, send func([]byte) error) error {
	marker := &responseStamp{}
	ctx = context.WithValue(ctx, responseKey{}, marker)
	body, err := c.Call(ctx, caller, name, args)
	if err != nil {
		return err
	}
	var permit *authorization.Permit
	if name == "delete" {
		permit, err = c.security.PublishDeletionResult(ctx, marker.stamp)
	} else {
		permit, err = c.security.Publish(ctx, marker.stamp)
	}
	if err != nil {
		return errAuthority
	}
	sendErr := send(body)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	releaseErr := permit.Release(cleanup)
	if releaseErr != nil {
		telemetry.Logger(ctx).ErrorContext(ctx, "releasing response authorization failed", "error", releaseErr)
	}
	if err := errors.Join(sendErr, releaseErr); err != nil {
		return errors.Join(errDelivery, err)
	}
	return nil
}

func flushResponse(w http.ResponseWriter) error {
	return http.NewResponseController(w).Flush()
}
