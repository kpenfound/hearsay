package journey

import (
	"net/http"
	"testing"

	"github.com/kpenfound/hearsay/client"
)

func decision(id, outcome string, day int) client.Record {
	return client.Record{Kind: client.KindDecision, Project: "p1", Decision: id, Outcome: outcome, Decider: "owner",
		Context: "Deliveries were failing under load.", Rationale: "It bounds the damage.", CreatedAt: at(day, 9)}
}

func TestADecisionStandsInItsBundleUntilAnotherReplacesItAndHistoryKeepsBoth(t *testing.T) {
	w := start(t, options{})
	project := client.EntityID(w.work, "p1", "")
	w.post(w.osmia, w.work, client.Record{Kind: client.KindProject, Project: "p1", Name: "Delivery", State: client.StateStarted, CreatedAt: at(1, 9)})
	first := w.post(w.osmia, w.work, decision("cap-3", "Cap retries at three.", 2))

	b, err := w.osmia.Bundle(t.Context(), project)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Decisions) != 1 || b.Decisions[0].ID != "cap-3" || b.Decisions[0].Decider != "owner" || b.Decisions[0].Poster != "osmia" ||
		b.Decisions[0].Document != first.Document || b.Decisions[0].Status != client.DecisionCurrent {
		t.Fatalf("the bundle's decisions are %+v, want cap-3 as the owner decided and osmia posted it", b.Decisions)
	}
	if len(b.Scope.Entities) != 1 || b.Scope.Entities[0].Name != "Delivery" || b.Scope.Entities[0].State != client.StateStarted {
		t.Errorf("the bundle's entities are %+v", b.Scope.Entities)
	}

	replacement := decision("cap-5", "Cap retries at five.", 3)
	replacement.Supersedes = "cap-3"
	second := w.post(w.osmia, w.work, replacement)
	b, err = w.osmia.Bundle(t.Context(), project)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Decisions) != 1 || b.Decisions[0].ID != "cap-5" || b.Decisions[0].Supersedes != "cap-3" {
		t.Fatalf("after the replacement the bundle's decisions are %+v, want cap-5 alone", b.Decisions)
	}

	history, err := w.osmia.DecisionHistory(t.Context(), second.Document)
	if err != nil {
		t.Fatal(err)
	}
	if len(history.Decisions) != 2 || history.Decisions[0].ID != "cap-3" || history.Decisions[0].Status != client.DecisionSuperseded ||
		history.Decisions[0].SupersededBy != "cap-5" || history.Decisions[1].ID != "cap-5" || history.Decisions[1].Status != client.DecisionCurrent ||
		history.Decisions[0].Rationale != "It bounds the damage." {
		t.Errorf("the history is %+v, want cap-3 superseded by cap-5, then cap-5, in full", history.Decisions)
	}

	doc, err := w.osmia.Document(t.Context(), second.Document)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Summary != "Cap retries at five." || doc.Distillation != nil || doc.Pending {
		t.Errorf("the decision's document is %+v, want its outcome with no model involved", doc)
	}
	if calls := w.model.received(); len(calls) != 0 {
		t.Errorf("the model was asked %d times about decisions and a project", len(calls))
	}

	loop := decision("cap-3", "Cap retries at three after all.", 4)
	loop.Supersedes = "cap-5"
	_, err = w.osmia.Post(t.Context(), w.work, loop)
	refused(t, err, http.StatusConflict, client.CodeConflict)
	elsewhere := decision("cap-5", "Cap retries at five.", 3)
	elsewhere.Workstream = "ws1"
	_, err = w.osmia.Post(t.Context(), w.work, elsewhere)
	refused(t, err, http.StatusConflict, client.CodeConflict)
}

func TestAWorkstreamsBundleCarriesItsProjectsDecisionsMarkedInherited(t *testing.T) {
	w := start(t, options{})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindProject, Project: "p1", Name: "Delivery", CreatedAt: at(1, 9)})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindWorkstream, Project: "p1", Workstream: "ws1", Name: "Retries", CreatedAt: at(1, 9)})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindWorkstream, Project: "p1", Workstream: "ws2", Name: "Alerts", CreatedAt: at(1, 9)})
	w.post(w.osmia, w.work, decision("policy", "Deliveries are at-least-once.", 2))
	own := decision("backoff", "Back off with jitter.", 3)
	own.Workstream = "ws1"
	w.post(w.osmia, w.work, own)
	other := decision("pager", "Page on five failures.", 3)
	other.Workstream = "ws2"
	w.post(w.osmia, w.work, other)

	b, err := w.osmia.Bundle(t.Context(), client.EntityID(w.work, "p1", "ws1"))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, d := range b.Decisions {
		got[d.ID] = d.Inherited
	}
	if len(got) != 2 || got["backoff"] || !got["policy"] {
		t.Errorf("the workstream's bundle serves %v (id: inherited), want its own backoff and the project's policy inherited", got)
	}

	whole, err := w.osmia.Bundle(t.Context(), client.EntityID(w.work, "p1", ""))
	if err != nil {
		t.Fatal(err)
	}
	if len(whole.Decisions) != 3 || len(whole.Scope.Entities) != 3 {
		t.Errorf("the project's bundle serves %d decisions over %d entities, want all three of each", len(whole.Decisions), len(whole.Scope.Entities))
	}
}
