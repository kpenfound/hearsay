package distill_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/kpenfound/hearsay/internal/distill"
)

func TestParse(t *testing.T) {
	long := strings.Repeat("The same sentence appears again and again. ", 3)
	tests := []struct {
		name   string
		answer string
		finish string
		input  int
		reason string
	}{
		{name: "a complete answer", answer: `{"summary":"It shipped.","outcome":"","open_questions":["Who owns it?"]}`, input: 500},
		{name: "an answer in a code fence", answer: "```json\n{\"summary\":\"x\",\"outcome\":\"\",\"open_questions\":[]}\n```", reason: distill.ReasonNotJSON},
		{name: "prose", answer: "Here is your summary.", reason: distill.ReasonNotJSON},
		{name: "an answer cut off at the limit", answer: `{"summary":"It sh`, finish: "length", reason: distill.ReasonCutOff},
		{name: "a missing field", answer: `{"summary":"It shipped.","outcome":""}`, reason: distill.ReasonSchema},
		{name: "an extra field", answer: `{"summary":"s","outcome":"","open_questions":[],"confidence":1}`, reason: distill.ReasonSchema},
		{name: "an empty summary", answer: `{"summary":"  ","outcome":"","open_questions":[]}`, reason: distill.ReasonSchema},
		{name: "too many questions", answer: `{"summary":"s","outcome":"","open_questions":["a","b","c","d","e","f"]}`, reason: distill.ReasonSchema},
		{name: "a summary longer than its record", answer: `{"summary":"` + strings.Repeat("word ", 100) + `","outcome":"","open_questions":[]}`, input: 40, reason: distill.ReasonValidation},
		{name: "a summary that repeats itself", answer: `{"summary":"` + long + `","outcome":"","open_questions":[]}`, input: 5000, reason: distill.ReasonValidation},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := distill.Parse(tc.answer, tc.finish, tc.input)
			if tc.reason == "" {
				if err != nil || got.Summary != "It shipped." || len(got.OpenQuestions) != 1 {
					t.Fatalf("Parse() = %+v, %v, want the answer", got, err)
				}
				return
			}
			refusal, ok := distill.AsRefusal(err)
			if !ok || refusal.Reason != tc.reason {
				t.Fatalf("Parse() = %v, want a refusal for %s", err, tc.reason)
			}
		})
	}
}

func TestInput(t *testing.T) {
	tests := []struct {
		name   string
		letter string
		count  int
		budget int
		cut    bool
	}{
		{name: "a record that fits is sent whole", letter: "z", count: 100, budget: 1000},
		{name: "a long record is cut to the budget", letter: "z", count: 2000, budget: 500, cut: true},
		{name: "a cut never splits a character", letter: "é", count: 1001, budget: 500, cut: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			text := strings.Repeat(tc.letter, tc.count)
			message, truncated := distill.Input("update", "T", text, tc.budget)
			kept := strings.Count(message, tc.letter) * len(tc.letter)
			switch {
			case len(message) > tc.budget:
				t.Errorf("Input() built %d bytes for a budget of %d", len(message), tc.budget)
			case !utf8.ValidString(message):
				t.Errorf("Input() split a character")
			case kept+truncated != len(text):
				t.Errorf("Input() kept %d bytes and reported %d cut of %d", kept, truncated, len(text))
			case (truncated > 0) != tc.cut || tc.cut != strings.Contains(message, "left out"):
				t.Errorf("Input() cut %d bytes and says so: %v, want cut: %v", truncated, strings.Contains(message, "left out"), tc.cut)
			}
		})
	}
}

func TestBudget(t *testing.T) {
	if got := distill.Budget(8192, 1024); got != (8192-1024-400)*3 {
		t.Errorf("Budget(8192, 1024) = %d", got)
	}
	if got := distill.Budget(1024, 1024); got != 0 {
		t.Errorf("Budget() with no room = %d, want 0", got)
	}
}
