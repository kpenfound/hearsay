package journey

import (
	"testing"

	"github.com/kpenfound/hearsay/client"
)

func TestTheOwnerExploresWhatIsHeldFromTheCommandLine(t *testing.T) {
	w := start(t, options{})
	w.model.on(func(modelCall) reply {
		return answer("The team moved webhook delivery onto the new queue and measured it.", "Delivery runs on the new queue.", "Who retires the old workers?")
	})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindProject, Project: "delivery", Name: "Webhook delivery", State: client.StateStarted, Status: "building", CreatedAt: at(1, 9)})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindWorkstream, Project: "delivery", Workstream: "queue", Name: "Move to the new queue", State: client.StateCompleted, CreatedAt: at(2, 9)})
	update := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "delivery", Workstream: "queue", Update: "cutover",
		Text: "Cut over at noon.\nLatency fell by half.", Author: "osmia-builder", CreatedAt: at(3, 12)})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindDecision, Project: "delivery", Decision: "at-least-once", Outcome: "Deliveries are at-least-once.",
		Decider: "owner", Context: "Receivers can dedupe.", CreatedAt: at(4, 9)})
	w.distilled(update.Document)
	scope := client.EntityID(w.work, "delivery", "")

	tests := []struct {
		golden string
		args   []string
	}{
		{"sources.txt", []string{"sources"}},
		{"entities.txt", []string{"entities", w.work}},
		{"docs.txt", []string{"docs", "--scope", scope}},
		{"doc.txt", []string{"doc", update.Document}},
		{"decisions.txt", []string{"decisions", "--scope", scope}},
		{"search.txt", []string{"search", "new queue", "--scope", w.work}},
		{"bundle.txt", []string{"bundle", scope}},
		{"status.txt", []string{"status"}},
		{"docs-as-kern.txt", []string{"docs", "--as", "kern", "--kind", "decision"}},
	}
	for _, tc := range tests {
		t.Run(tc.golden, func(t *testing.T) {
			w.t = t
			w.golden(tc.golden, w.cli(tc.args...))
		})
	}
	w.t = t

	asJSON := w.cli("decisions", "--scope", scope, "--json")
	if len(asJSON) == 0 || asJSON[0] != '[' {
		t.Errorf("--json printed %q, want the API's own JSON list", asJSON)
	}
}
