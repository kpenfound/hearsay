package authorization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// WithSources supplies the configured sources needed for retained resync catch-up.
func (a Authority) WithSources(sources []connector.SourceConfig) Authority {
	a.SourceIDs = make([]string, 0, len(sources))
	for _, source := range sources {
		a.SourceIDs = append(a.SourceIDs, source.ID)
	}
	return a
}

func (a Authority) bootstrap(ctx context.Context) error {
	head, _, err := a.load(ctx)
	if err != nil {
		return err
	}
	if _, ok := head.Pending["bootstrap"]; !ok {
		return nil
	}
	stats, err := a.Backend.Stats(ctx)
	if err != nil {
		return err
	}
	var after uint64
	for {
		pending, err := a.Backend.PendingThrough(ctx, stats.Sequence, after, 128)
		if err != nil {
			return err
		}
		if len(pending) == 0 {
			break
		}
		for _, record := range pending {
			after = record.Receipt.Sequence
			if !strings.HasPrefix(record.Kind, "ingest.") {
				continue
			}
			env, err := ingress.Decode(record)
			if err != nil {
				return err
			}
			if env.Kind == "ingest.conversation" {
				continue
			}
			f := Fence{ID: operationID(env), Scope: env.Source, Kind: securityKind(env)}
			raw, err := json.Marshal(accepted{Owner: record.Owner, Receipt: record.Receipt.ID})
			if err != nil {
				return fmt.Errorf("encoding retained security receipt: %w", err)
			}
			if err := a.bootstrapFence(ctx, f, "authorization.accepted", raw, nil); err != nil {
				return err
			}
		}
	}
	for _, source := range a.SourceIDs {
		raw, err := a.Backend.LoadState(ctx, "connector.resync", source)
		if err != nil {
			return err
		}
		if raw.Version == 0 {
			continue
		}
		all := map[string]connector.Resync{}
		if err := json.Unmarshal(raw.Data, &all); err != nil {
			return fmt.Errorf("decoding retained resync obligations: %w", err)
		}
		for _, obligation := range all {
			if !obligation.Owed {
				continue
			}
			identity, _ := json.Marshal([]any{source, obligation.Container, obligation.Generation})
			sum := sha256.Sum256(identity)
			f := Fence{ID: "retained-resync-" + hex.EncodeToString(sum[:]), Scope: source + "/" + obligation.Container, Kind: Resync}
			evidence := []inbox.Change{{Namespace: "connector.resync", Key: source, Expected: raw.Version, CheckOnly: true}}
			if err := a.bootstrapFence(ctx, f, "authorization.resync", []byte("armed"), evidence); err != nil {
				return err
			}
		}
	}
	for {
		head, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		if _, ok := head.Pending["bootstrap"]; !ok {
			return nil
		}
		if head.Epoch == ^uint64(0) {
			return ErrUnsafe
		}
		delete(head.Pending, "bootstrap")
		head.Epoch++
		err = a.save(ctx, version, head, nil)
		if errors.Is(err, inbox.ErrConflict) {
			continue
		}
		return err
	}
}

func (a Authority) bootstrapFence(ctx context.Context, f Fence, namespace string, data []byte, evidence []inbox.Change) error {
	for {
		head, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		if _, ok := head.Pending["bootstrap"]; !ok {
			return nil
		}
		existing, err := a.Backend.LoadState(ctx, namespace, f.ID)
		if err != nil {
			return err
		}
		if _, ok := head.Pending[f.ID]; ok && existing.Version != 0 {
			return nil
		}
		if head.Epoch == ^uint64(0) {
			return ErrUnsafe
		}
		head.Epoch++
		f.Epoch = head.Epoch
		if f.Kind == Deletion || f.Kind == Policy {
			head.RedactionEpoch = head.Epoch
		}
		head.Pending[f.ID] = f
		changes := append([]inbox.Change{}, evidence...)
		changes = append(changes, inbox.Change{Namespace: namespace, Key: f.ID, Expected: existing.Version, Data: data})
		err = a.save(ctx, version, head, changes)
		if errors.Is(err, inbox.ErrConflict) && len(evidence) == 0 {
			continue
		}
		return err
	}
}
