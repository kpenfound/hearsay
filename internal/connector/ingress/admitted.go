package ingress

import (
	"context"
	"fmt"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// AdmittedFactory accepts source-stage emissions and confirms replay synchronously.
// It is used only during explicitly admitted authoritative source work.
func AdmittedFactory(backend inbox.Backend, guard AdmissionGuard, writer Writer, replayGuard ReplayGuard, fence uint64) connector.AcceptanceFactory {
	factory := Factory(backend, guard)
	return func(source, kind string, validate func(string, []byte) error) connector.Acceptance {
		return &admittedAcceptance{Acceptance: factory(source, kind, validate), backend: backend, writer: writer, guard: replayGuard, fence: fence}
	}
}

type admittedAcceptance struct {
	connector.Acceptance
	backend inbox.Backend
	writer  Writer
	guard   ReplayGuard
	fence   uint64
}

func (a *admittedAcceptance) Accept(ctx context.Context, caller, identity string, payload []byte) (inbox.Receipt, error) {
	receipt, err := a.Acceptance.Accept(ctx, caller, identity, payload)
	if err != nil {
		return inbox.Receipt{}, err
	}
	record, err := a.Lookup(ctx, caller, receipt.ID)
	if err != nil {
		return inbox.Receipt{}, err
	}
	commit := func(ctx context.Context) error {
		out, err := a.writer.Commit(ctx, record)
		if err != nil {
			return err
		}
		if !out.Resolved() {
			return fmt.Errorf("source replay did not confirm an outcome")
		}
		if err := a.backend.RecordOutcome(ctx, inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: out, Fence: a.fence}); err != nil {
			return fmt.Errorf("recording source replay: %w", err)
		}
		return nil
	}
	if a.guard != nil {
		err = a.guard(ctx, record, commit)
	} else {
		err = commit(ctx)
	}
	if err != nil {
		return inbox.Receipt{}, err
	}
	return receipt, nil
}
