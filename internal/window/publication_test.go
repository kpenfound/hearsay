package window_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/control/controltest"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/window"
)

type refusePublication struct{ inbox.Backend }

func (b refusePublication) Accept(ctx context.Context, batch inbox.Batch) (inbox.BatchResult, error) {
	for _, change := range batch.Changes {
		if change.Namespace == control.Generations {
			return inbox.BatchResult{}, inbox.ErrStorage
		}
	}
	return b.Backend.Accept(ctx, batch)
}

func TestWindowPublicationRefusalRetainsCurrentGeneration(t *testing.T) {
	store := controltest.Open(t)
	last := control.PublishGeneration{WindowID: "previous", Generation: 4, CompletedAt: time.Now().Add(-time.Hour)}
	if _, err := control.Put(t.Context(), store, control.Generations, control.Current, 0, 0, last); err != nil {
		t.Fatal(err)
	}
	c := newClock()
	if _, err := control.Put(t.Context(), store, window.StateNamespace, control.Current, 0, 0,
		window.Progress{State: "complete", LastSuccessful: last, NextAt: c.Now()}); err != nil {
		t.Fatal(err)
	}
	stopIngest := launch(t, func(ctx context.Context) error {
		return control.RunParticipant(ctx, store, "ingress", []control.Stage{control.Ingest},
			func(context.Context, control.Assignment) (control.StageResult, error) {
				return control.StageResult{Complete: true}, nil
			})
	})
	defer stopIngest()
	stopPeers := peers(t, store, func(context.Context, control.Assignment) (control.StageResult, error) {
		return control.StageResult{Complete: true}, nil
	})
	defer stopPeers()
	run, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := (window.Coordinator{Backend: refusePublication{store}, Clock: c}).Run(run)
	if !errors.Is(err, inbox.ErrStorage) {
		t.Fatalf("publication refusal = %v", err)
	}
	current, err := control.Read[control.PublishGeneration](t.Context(), store, control.Generations, control.Current)
	if err != nil || current.Value.Generation != 4 {
		t.Fatalf("failed publication = %+v, %v", current, err)
	}
	status, err := window.ReadStatus(t.Context(), store, c.Now())
	if err != nil || status.State == "complete" || status.Window.Stage != control.Projection {
		t.Fatalf("partial progress = %+v, %v", status, err)
	}
	stop := launch(t, (window.Coordinator{Backend: store, Clock: c}).Run)
	finished := waitProgress(t, store, func(p window.Progress) bool { return p.State == "complete" })
	if finished.LastSuccessful.Generation != 5 || finished.Window.ID != status.Window.ID {
		t.Fatalf("publication recovery = %+v", finished)
	}
	stop()
}
