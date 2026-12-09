package journey

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/client/hearsaytest"
)

func TestTheStandInAcceptsAndRefusesPostsAsTheServiceDoes(t *testing.T) {
	w := start(t, options{})
	standIn := hearsaytest.New([]string{w.work, w.private}, map[string]hearsaytest.Caller{
		osmiaToken: {Name: "osmia", Reads: []string{w.work}, Posts: []string{w.work}},
		ownerToken: {Name: "owner", Owner: true},
	})
	t.Cleanup(standIn.Close)

	steps := []struct {
		name   string
		token  string
		source string
		body   string
		status int
		code   string
	}{
		{"a project", osmiaToken, w.work, `{"kind":"project","project":"p1","name":"Delivery","created_at":"2026-03-01T09:00:00Z"}`, 202, ""},
		{"the same project again", osmiaToken, w.work, `{"kind":"project","project":"p1","name":"Delivery","created_at":"2026-03-01T09:00:00Z"}`, 204, ""},
		{"a revision of it", osmiaToken, w.work, `{"kind":"project","project":"p1","name":"Delivery v2","created_at":"2026-03-01T09:00:00Z"}`, 202, ""},
		{"a decision", osmiaToken, w.work, `{"kind":"decision","project":"p1","decision":"a","outcome":"A.","decider":"owner","created_at":"2026-03-02T09:00:00Z"}`, 202, ""},
		{"a decision replacing it", osmiaToken, w.work, `{"kind":"decision","project":"p1","decision":"b","outcome":"B.","decider":"owner","supersedes":"a","created_at":"2026-03-03T09:00:00Z"}`, 202, ""},
		{"a supersession loop", osmiaToken, w.work, `{"kind":"decision","project":"p1","decision":"a","outcome":"A again.","decider":"owner","supersedes":"b","created_at":"2026-03-04T09:00:00Z"}`, 409, client.CodeConflict},
		{"a decision id held elsewhere", osmiaToken, w.work, `{"kind":"decision","project":"p1","workstream":"ws","decision":"b","outcome":"B.","decider":"owner","created_at":"2026-03-03T09:00:00Z"}`, 409, client.CodeConflict},
		{"an invalid record", osmiaToken, w.work, `{"kind":"update","project":"p1","update":"u","text":"t","name":"n","created_at":"2026-03-01T09:00:00Z"}`, 400, client.CodeInvalid},
		{"a source the agent may not post to", osmiaToken, w.private, `{"kind":"project","project":"p1","name":"n","created_at":"2026-03-01T09:00:00Z"}`, 403, client.CodeForbidden},
		{"an unknown token", "nobody-was-given-this", w.work, `{"kind":"project","project":"p1","name":"n","created_at":"2026-03-01T09:00:00Z"}`, 401, client.CodeUnauthorized},
		{"deleting what is not held", osmiaToken, w.work, `{"kind":"update","project":"p1","update":"never","deleted":true}`, 204, ""},
		{"deleting a decision", osmiaToken, w.work, `{"kind":"decision","project":"p1","decision":"b","deleted":true}`, 202, ""},
		{"the owner posting", ownerToken, w.private, `{"kind":"project","project":"p9","name":"Mine","created_at":"2026-03-01T09:00:00Z"}`, 202, ""},
	}
	post := func(base, token, source, body string) (int, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/hooks/"+source, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		var refusal client.Error
		_ = json.Unmarshal(raw, &refusal)
		return resp.StatusCode, refusal.Code
	}
	for _, step := range steps {
		for name, base := range map[string]string{"the service": w.url, "the stand-in": standIn.URL} {
			status, code := post(base, step.token, step.source, step.body)
			if status != step.status || code != step.code {
				t.Errorf("%s: %s answered %d %q, want %d %q", step.name, name, status, code, step.status, step.code)
			}
		}
	}

	want, err := w.osmia.Bundle(t.Context(), client.EntityID(w.work, "p1", ""))
	if err != nil {
		t.Fatal(err)
	}
	got, err := (&client.Client{URL: standIn.URL, Token: osmiaToken}).Bundle(t.Context(), client.EntityID(w.work, "p1", ""))
	if err != nil {
		t.Fatal(err)
	}
	if ids(got.Decisions, decisionID) != ids(want.Decisions, decisionID) || ids(want.Decisions, decisionID) != "[a]" {
		t.Errorf("after the same posts the stand-in's bundle stands %s and the service's %s, want [a] from both",
			ids(got.Decisions, decisionID), ids(want.Decisions, decisionID))
	}
	if stored := standIn.Posted(); len(stored) != 6 || stored[0].Poster != "osmia" || stored[5].Poster != "owner" {
		t.Errorf("the stand-in recorded %d stored posts, want the six that were accepted", len(stored))
	}
}

func decisionID(d client.Decision) string { return d.ID }
