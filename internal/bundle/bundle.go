// Package bundle assembles the context bundle of a scope and holds it to a
// token budget.
package bundle

import (
	"encoding/json"

	"github.com/kpenfound/hearsay/client"
)

// Budget is the size a bundle is held to, in tokens estimated at four
// characters each.
const Budget = 2000

// The most of each section a bundle starts with, before the budget.
const (
	MaxRecent    = 5
	MaxQuestions = 5
)

// Build assembles a bundle from what the store holds for a scope. Only the
// decisions that stand are served, without their context and rationale: the
// decision's document holds the full record.
func Build(scope string, entities []client.Entity, decisions []client.Decision, recent []client.Item, questions []client.Question) client.Bundle {
	b := client.Bundle{
		Scope:         client.BundleScope{ID: scope, Entities: entities},
		Decisions:     []client.Decision{},
		Recent:        recent,
		OpenQuestions: questions,
		Handles:       []string{client.CallGetL1, client.CallGetL0, client.CallSearch, client.CallDecisionHistory},
	}
	for _, d := range decisions {
		if d.Status != client.DecisionCurrent {
			continue
		}
		d.Context, d.Rationale, d.RejectedOptions = "", "", nil
		b.Decisions = append(b.Decisions, d)
	}
	if b.Scope.Entities == nil {
		b.Scope.Entities = []client.Entity{}
	}
	if len(b.Recent) > MaxRecent {
		b.Recent = b.Recent[:MaxRecent]
	}
	if b.Recent == nil {
		b.Recent = []client.Item{}
	}
	if len(b.OpenQuestions) > MaxQuestions {
		b.OpenQuestions = b.OpenQuestions[:MaxQuestions]
	}
	if b.OpenQuestions == nil {
		b.OpenQuestions = []client.Question{}
	}
	return b
}

// Tokens estimates the size of a bundle as it is served.
func Tokens(b client.Bundle) int {
	body, err := json.Marshal(b)
	if err != nil {
		return 0
	}
	return (len(body) + 3) / 4
}

// Trimmed counts what Trim dropped from each section.
type Trimmed struct {
	OpenQuestions int
	Recent        int
	Entities      int
	Decisions     int
}

// Trim drops from the bottom until the bundle fits the budget: open
// questions first, then recent documents, then the entities beyond the
// scope's own, then inherited decisions, then the oldest decisions. The
// scope's first entity and its newest decision are never dropped.
func Trim(b client.Bundle, budget int) (client.Bundle, Trimmed) {
	var t Trimmed
	for Tokens(b) > budget {
		switch {
		case len(b.OpenQuestions) > 0:
			b.OpenQuestions = b.OpenQuestions[:len(b.OpenQuestions)-1]
			t.OpenQuestions++
		case len(b.Recent) > 0:
			b.Recent = b.Recent[:len(b.Recent)-1]
			t.Recent++
		case len(b.Scope.Entities) > 1:
			b.Scope.Entities = b.Scope.Entities[:len(b.Scope.Entities)-1]
			t.Entities++
		case len(b.Decisions) > 1:
			drop := len(b.Decisions) - 1
			for i := len(b.Decisions) - 1; i > 0; i-- {
				if b.Decisions[i].Inherited {
					drop = i
					break
				}
			}
			b.Decisions = append(b.Decisions[:drop:drop], b.Decisions[drop+1:]...)
			t.Decisions++
		default:
			return b, t
		}
	}
	return b, t
}
