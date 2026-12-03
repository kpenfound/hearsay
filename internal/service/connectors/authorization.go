package connectors

import (
	"context"
	"errors"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service"
)

type hostedAccess struct{ runtime *connector.Runtime }

func (h *hostedAccess) claims(env ingress.Envelope) (string, []connector.AccessClaim, bool) {
	return h.runtime.AcceptedAccess(env.Source, env.Kind, env.Caller, env.Payload)
}

func (h *hostedAccess) source() service.SourceAccess {
	return service.SourceAccess{Domains: func() []connector.AccessDomain { return h.runtime.AccessDomains() }, Claims: h.claims}
}

func secureDeps(ctx context.Context, digest, deployment string, sources []connector.SourceConfig, access *hostedAccess, deps *Deps) error {
	if deps.Control == nil {
		return nil
	}
	authority := authorization.Authority{Backend: deps.Control, Digest: digest}.WithSources(sources)
	authority.Writes = authorization.NewWrites()
	authority.Claims = access.claims
	if err := authority.RecoverOwner(ctx, deployment, nil); err != nil {
		return err
	}
	if err := authority.Initialize(ctx); err != nil {
		return err
	}
	if deps.Resyncs == nil {
		resyncs := connector.LocalResyncs{Backend: deps.Control}
		if err := authority.RecoverResyncs(ctx, resyncs.Owe); err != nil {
			return err
		}
	}
	if err := reconcileAccepted(authority)(ctx); err != nil {
		return err
	}
	admission, replay, resync := deps.AdmissionGuard, deps.ReplayGuard, deps.ResyncAdmission
	deps.AdmissionGuard = func(ctx context.Context, env ingress.Envelope, next func(context.Context) (inbox.Receipt, error)) (inbox.Receipt, error) {
		return authority.AdmissionGuard(ctx, env, func(ctx context.Context) (inbox.Receipt, error) {
			if admission != nil {
				return admission(ctx, env, next)
			}
			return next(ctx)
		})
	}
	deps.ReplayGuard = func(ctx context.Context, record inbox.Record, next func(context.Context) error) error {
		return authority.ReplayGuard(ctx, record, func(ctx context.Context) error {
			if replay != nil {
				return replay(ctx, record, next)
			}
			return next(ctx)
		})
	}
	deps.ResyncAdmission = func(ctx context.Context, source, container string, next func(context.Context) error) error {
		return authority.ResyncAdmission(ctx, source, container, func(ctx context.Context) error {
			if resync != nil {
				return resync(ctx, source, container, next)
			}
			return next(ctx)
		})
	}
	return nil
}

type securedResyncs struct {
	connector.ResyncStore
	authority authorization.Authority
}

func (s securedResyncs) Finish(ctx context.Context, source string, walk connector.Resync) (bool, error) {
	finished, err := s.ResyncStore.Finish(ctx, source, walk)
	if err != nil || !finished {
		return finished, err
	}
	all, err := s.Resyncs(ctx, source)
	if err != nil {
		return false, err
	}
	for _, settled := range all {
		if settled.Container != walk.Container {
			continue
		}
		if settled.Owed || settled.Generation != walk.Generation {
			return false, nil
		}
		if err := s.authority.CompleteResync(ctx, source, settled); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, errors.New("settled source obligation is missing")
}

func reconcileAccepted(authority authorization.Authority) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := authority.SettleAbandoned(ctx); err != nil {
			return err
		}
		return authority.Reconcile(ctx)
	}
}
