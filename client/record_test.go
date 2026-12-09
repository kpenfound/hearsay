package client_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/client"
)

func TestParseRecord(t *testing.T) {
	const when = `"created_at":"2026-03-01T09:00:00Z"`
	tests := []struct {
		name     string
		body     string
		artifact string
		refusal  string
	}{
		{name: "a project", body: `{"kind":"project","project":"p1","name":"Delivery","state":"started","status":"building",` + when + `}`, artifact: "p1"},
		{name: "a workstream", body: `{"kind":"workstream","project":"p1","workstream":"ws/1","name":"Retries",` + when + `}`, artifact: "p1#ws/1"},
		{name: "an update on a project", body: `{"kind":"update","project":"p1","update":"u.1","text":"Done.",` + when + `}`, artifact: "p1:update:u.1"},
		{name: "an update on a workstream", body: `{"kind":"update","project":"p1","workstream":"ws","update":"u","text":"Done.",` + when + `}`, artifact: "p1#ws:update:u"},
		{name: "a document", body: `{"kind":"document","project":"p1","document":"spec","name":"Spec","body":"# Spec",` + when + `}`, artifact: "p1:document:spec"},
		{name: "a decision", body: `{"kind":"decision","project":"p1","decision":"d1","outcome":"Yes.","decider":"committee","supersedes":"d0","question":"retry-cap",` + when + `}`, artifact: "p1:decision:d1"},
		{name: "a deletion", body: `{"kind":"document","project":"p1","document":"spec","deleted":true}`, artifact: "p1:document:spec"},

		{name: "a project with a workstream", body: `{"kind":"project","project":"p1","workstream":"ws","name":"n",` + when + `}`, refusal: "workstream does not belong on a project"},
		{name: "a project id with a space", body: `{"kind":"project","project":"p 1","name":"n",` + when + `}`, refusal: "project must be"},
		{name: "a workstream without its id", body: `{"kind":"workstream","project":"p1","name":"n",` + when + `}`, refusal: "needs a workstream id"},
		{name: "an update without text", body: `{"kind":"update","project":"p1","update":"u","text":"  ",` + when + `}`, refusal: "text is required"},
		{name: "an update with a state", body: `{"kind":"update","project":"p1","update":"u","text":"t","state":"started",` + when + `}`, refusal: "state does not belong on a update"},
		{name: "a state nobody defined", body: `{"kind":"project","project":"p1","name":"n","state":"paused",` + when + `}`, refusal: "state must be"},
		{name: "a status without a state", body: `{"kind":"project","project":"p1","name":"n","status":"x",` + when + `}`, refusal: "status requires state"},
		{name: "a null field", body: `{"kind":"project","project":"p1","name":null,` + when + `}`, refusal: "name must not be null"},
		{name: "updated before created", body: `{"kind":"project","project":"p1","name":"n",` + when + `,"updated_at":"2026-02-01T09:00:00Z"}`, refusal: "updated_at must not be earlier"},
		{name: "a relative url", body: `{"kind":"project","project":"p1","name":"n","url":"/x",` + when + `}`, refusal: "url must be"},
		{name: "a decision without an outcome", body: `{"kind":"decision","project":"p1","decision":"d","decider":"owner",` + when + `}`, refusal: "outcome is required"},
		{name: "a decision superseding itself", body: `{"kind":"decision","project":"p1","decision":"d","outcome":"o","decider":"owner","supersedes":"d",` + when + `}`, refusal: "cannot supersede itself"},
		{name: "a question with a space", body: `{"kind":"decision","project":"p1","decision":"d","outcome":"o","decider":"owner","question":"retry cap",` + when + `}`, refusal: "question must be"},
		{name: "an empty rejected option", body: `{"kind":"decision","project":"p1","decision":"d","outcome":"o","decider":"owner","rejected_options":[""],` + when + `}`, refusal: "rejected_options entries"},
		{name: "a deletion with a name", body: `{"kind":"project","project":"p1","deleted":true,"name":"n"}`, refusal: "a deletion carries only ids"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := client.ParseRecord([]byte(tc.body))
			if tc.refusal != "" {
				if !errors.Is(err, client.ErrInvalid) || !strings.Contains(err.Error(), tc.refusal) {
					t.Fatalf("ParseRecord() = %v, want a refusal mentioning %q", err, tc.refusal)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseRecord() refused a valid record: %v", err)
			}
			if got, _ := rec.Artifact(); got != tc.artifact {
				t.Errorf("Artifact() = %q, want %q", got, tc.artifact)
			}
		})
	}
}
