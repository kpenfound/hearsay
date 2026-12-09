package distill

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const system = `You distill one record of a team's work into a short structured note for coding agents.
Use only what the record says. Do not add facts, names or dates it does not state.
summary: two to four plain sentences saying what the record is about and what it establishes.
outcome: one sentence stating what was concluded or decided, or an empty string when nothing was.
open_questions: questions the record leaves unanswered, each one sentence, or an empty list.
Answer with the JSON object only.`

const schemaName = "distillation"

const schema = `{
  "type": "object",
  "additionalProperties": false,
  "required": ["summary", "outcome", "open_questions"],
  "properties": {
    "summary": {"type": "string", "minLength": 1, "maxLength": 1200},
    "outcome": {"type": "string", "maxLength": 400},
    "open_questions": {"type": "array", "maxItems": 5, "items": {"type": "string", "minLength": 1, "maxLength": 300}}
  }
}`

const (
	maxSummary   = 1200
	maxOutcome   = 400
	maxQuestions = 5
	maxQuestion  = 300

	promptOverheadTokens = 400
	charsPerToken        = 3
)

// PromptVersion identifies the system prompt and answer schema, so a
// document records which wording produced it.
var PromptVersion = func() string {
	sum := sha256.Sum256([]byte(system + "\x00" + schema))
	return hex.EncodeToString(sum[:6])
}()

// Budget is how many characters of a record fit a model served with
// contextTokens of context once the prompt and an answer of maxTokens are
// allowed for. It assumes three characters to a token, which undercounts
// what fits rather than overrunning the context.
func Budget(contextTokens, maxTokens int) int {
	return max(0, contextTokens-maxTokens-promptOverheadTokens) * charsPerToken
}

const truncationNote = "\n\n[The rest of this record was left out: it is longer than the model is given.]"

// Input builds the user message for a record and reports how many
// characters of the record did not fit the budget.
func Input(kind, title, text string, budget int) (message string, truncated int) {
	head := "Kind: " + kind + "\nTitle: " + title + "\n\n"
	room := budget - len(head) - len(truncationNote)
	if len(text) <= room {
		return head + text, 0
	}
	cut := max(0, room)
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return head + text[:cut] + truncationNote, len(text) - cut
}

// The ways an answer is refused.
const (
	ReasonCutOff     = "cut_off"
	ReasonNotJSON    = "unparseable_json"
	ReasonSchema     = "schema_violation"
	ReasonValidation = "failed_validation"
)

// Answer is what the model is asked for.
type Answer struct {
	Summary       string   `json:"summary"`
	Outcome       string   `json:"outcome"`
	OpenQuestions []string `json:"open_questions"`
}

// Refusal is an answer the distiller will not store, and which of the
// reasons applies.
type Refusal struct {
	Reason string
	detail string
}

func (r *Refusal) Error() string {
	return "the model's answer was refused: " + r.Reason + ": " + r.detail
}

// Parse checks a model's answer against the schema and the record it was
// asked about. inputChars is the length of that record's text: a summary
// longer than its source is not a summary.
func Parse(content, finishReason string, inputChars int) (Answer, error) {
	refuse := func(reason, format string, args ...any) (Answer, error) {
		return Answer{}, &Refusal{Reason: reason, detail: fmt.Sprintf(format, args...)}
	}
	trimmed := strings.TrimSpace(content)
	if !json.Valid([]byte(trimmed)) {
		if finishReason == "length" {
			return refuse(ReasonCutOff, "the answer ran into the output limit")
		}
		return refuse(ReasonNotJSON, "the answer is not JSON")
	}
	var answer Answer
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&answer); err != nil {
		return refuse(ReasonSchema, "the answer does not have the three fields alone")
	}
	var present map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &present); err != nil || len(present) != 3 {
		return refuse(ReasonSchema, "the answer does not have the three fields alone")
	}
	answer.Summary, answer.Outcome = strings.TrimSpace(answer.Summary), strings.TrimSpace(answer.Outcome)
	switch {
	case answer.Summary == "":
		return refuse(ReasonSchema, "the summary is empty")
	case len(answer.Summary) > maxSummary || len(answer.Outcome) > maxOutcome || len(answer.OpenQuestions) > maxQuestions:
		return refuse(ReasonSchema, "a field is over its limit")
	}
	for i, q := range answer.OpenQuestions {
		answer.OpenQuestions[i] = strings.TrimSpace(q)
		if answer.OpenQuestions[i] == "" || len(q) > maxQuestion {
			return refuse(ReasonSchema, "an open question is empty or over its limit")
		}
	}
	if inputChars > 0 && len(answer.Summary) > inputChars && len(answer.Summary) > 400 {
		return refuse(ReasonValidation, "the summary is longer than the record")
	}
	if repeats(answer.Summary) {
		return refuse(ReasonValidation, "the summary repeats itself")
	}
	return answer, nil
}

func repeats(s string) bool {
	seen := map[string]int{}
	for _, sentence := range strings.FieldsFunc(s, func(r rune) bool { return r == '.' || r == '\n' }) {
		sentence = strings.ToLower(strings.TrimSpace(sentence))
		if len(sentence) < 20 {
			continue
		}
		seen[sentence]++
		if seen[sentence] >= 3 {
			return true
		}
	}
	return false
}

// AsRefusal reports the refusal err is, if it is one.
func AsRefusal(err error) (*Refusal, bool) {
	var r *Refusal
	ok := errors.As(err, &r)
	return r, ok
}
