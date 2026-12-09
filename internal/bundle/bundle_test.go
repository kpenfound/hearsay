package bundle_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/bundle"
)

func full() client.Bundle {
	entities := []client.Entity{{ID: "work:s:p", Name: "Project"}, {ID: "work:s:p#a", Name: "A"}, {ID: "work:s:p#b", Name: "B"}}
	var decisions []client.Decision
	for i := range 6 {
		decisions = append(decisions, client.Decision{ID: fmt.Sprintf("d%d", i), Outcome: strings.Repeat("o", 200), Status: client.DecisionCurrent,
			Inherited: i%2 == 1, Context: "dropped from the bundle", Rationale: "dropped too"})
	}
	decisions = append(decisions, client.Decision{ID: "old", Outcome: "replaced", Status: client.DecisionSuperseded})
	var recent []client.Item
	var questions []client.Question
	for i := range 8 {
		recent = append(recent, client.Item{ID: fmt.Sprintf("l1:s:p:update:%d", i), Line: strings.Repeat("r", 200)})
		questions = append(questions, client.Question{Line: strings.Repeat("q", 200), Document: fmt.Sprintf("l1:s:p:update:%d", i)})
	}
	return bundle.Build("work:s:p", entities, decisions, recent, questions)
}

func TestBuildServesOnlyStandingDecisionsWithoutTheirReasoning(t *testing.T) {
	b := full()
	if len(b.Decisions) != 6 || len(b.Recent) != bundle.MaxRecent || len(b.OpenQuestions) != bundle.MaxQuestions {
		t.Fatalf("Build() kept %d decisions, %d recent and %d questions", len(b.Decisions), len(b.Recent), len(b.OpenQuestions))
	}
	for _, d := range b.Decisions {
		if d.Context != "" || d.Rationale != "" || d.Status != client.DecisionCurrent {
			t.Errorf("decision %s is served as %+v", d.ID, d)
		}
	}
}

func TestTrimDropsFromTheBottomUntilTheBundleFits(t *testing.T) {
	whole := bundle.Tokens(full())
	if got, trimmed := bundle.Trim(full(), whole); bundle.Tokens(got) != whole || trimmed != (bundle.Trimmed{}) {
		t.Fatalf("Trim() changed a bundle that fits: %+v", trimmed)
	}
	for budget := whole - 1; budget > 0; budget -= 20 {
		got, trimmed := bundle.Trim(full(), budget)
		questions, recent, entities, decisions := len(got.OpenQuestions), len(got.Recent), len(got.Scope.Entities), len(got.Decisions)
		switch {
		case recent < bundle.MaxRecent && questions > 0:
			t.Fatalf("at %d tokens a recent document was dropped while %d open questions remain", budget, questions)
		case entities < 3 && recent > 0:
			t.Fatalf("at %d tokens an entity was dropped while %d recent documents remain", budget, recent)
		case decisions < 6 && entities > 1:
			t.Fatalf("at %d tokens a decision was dropped while %d entities remain", budget, entities)
		case entities < 1 || decisions < 1 || got.Decisions[0].ID != "d0":
			t.Fatalf("at %d tokens the scope's own entity or its newest decision was dropped", budget)
		}
		floor := questions == 0 && recent == 0 && entities == 1 && decisions == 1
		if bundle.Tokens(got) > budget && !floor {
			t.Fatalf("at %d tokens Trim() left %d with more to drop", budget, bundle.Tokens(got))
		}
		if trimmed.OpenQuestions != bundle.MaxQuestions-questions || trimmed.Recent != bundle.MaxRecent-recent || trimmed.Decisions != 6-decisions {
			t.Fatalf("at %d tokens Trim() reported %+v for %d questions, %d recent and %d decisions left", budget, trimmed, questions, recent, decisions)
		}
	}
}

func TestTrimDropsInheritedDecisionsBeforeTheScopesOwn(t *testing.T) {
	b := full()
	b.OpenQuestions, b.Recent, b.Scope.Entities = nil, nil, b.Scope.Entities[:1]
	got, _ := bundle.Trim(b, bundle.Tokens(b)-1)
	var ids []string
	for _, d := range got.Decisions {
		ids = append(ids, d.ID)
	}
	if fmt.Sprint(ids) != "[d0 d1 d2 d3 d4]" {
		t.Errorf("Trim() kept %v, want the last inherited decision d5 dropped first", ids)
	}
}
