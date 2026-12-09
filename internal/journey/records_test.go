package journey

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/distill"
)

func TestAnUpdateAnAgentPostsIsDistilledAndFoundBySearchWithWhatProducedIt(t *testing.T) {
	w := start(t, options{})
	w.model.on(func(modelCall) reply {
		return answer("The retry cap for webhook delivery was raised after a burst of dropped events.", "Retries are capped at five.", "Who owns the dashboard alert?")
	})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindProject, Project: "p1", Name: "Delivery", CreatedAt: at(1, 9)})
	posted := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u1",
		Text: "We saw zebra-striped failures in the queue overnight and bumped the limit.", CreatedAt: at(2, 9)})
	if !posted.Stored || posted.Record == "" || posted.Document == "" {
		t.Fatalf("the post answered %+v, want a stored record and its document", posted)
	}

	doc := w.distilled(posted.Document)
	if doc.Summary != "The retry cap for webhook delivery was raised after a burst of dropped events." || doc.Outcome != "Retries are capped at five." {
		t.Errorf("the document holds summary %q and outcome %q, want the model's", doc.Summary, doc.Outcome)
	}
	if len(doc.OpenQuestions) != 1 || doc.OpenQuestions[0] != "Who owns the dashboard alert?" {
		t.Errorf("open questions are %v, want the model's one", doc.OpenQuestions)
	}
	if !strings.Contains(doc.Text, "zebra-striped") || doc.Record != posted.Record {
		t.Errorf("the document's text or record is not the posted update's: record %s", doc.Record)
	}
	by := doc.Distillation
	if by.Model != "stand-in-model" || by.PromptVersion != distill.PromptVersion || by.ContextTokens != 8192 || by.Attempts != 1 ||
		by.InputChars != len(doc.Text) || by.TruncatedChars != 0 || by.Endpoint == "" || by.At.IsZero() {
		t.Errorf("the distillation is recorded as %+v", *by)
	}

	for _, query := range []string{"retry cap", "zebra-striped"} {
		found, err := w.osmia.Search(t.Context(), client.SearchArgs{Query: query})
		if err != nil {
			t.Fatal(err)
		}
		if len(found.Documents) != 1 || found.Documents[0].ID != posted.Document || found.Truncated {
			t.Errorf("searching %q found %s, want the update alone", query, ids(found.Documents, func(h client.Hit) string { return h.ID }))
		}
	}

	calls := w.model.received()
	if len(calls) != 1 {
		t.Fatalf("the model was asked %d times, want once: a project is described without it", len(calls))
	}
	if calls[0].ResponseFormat.Type != "json_schema" || calls[0].ResponseFormat.JSONSchema.Schema["type"] != "object" {
		t.Errorf("the schema was not sent at response_format.json_schema.schema: %+v", calls[0].ResponseFormat)
	}
	if !strings.Contains(calls[0].user(), "zebra-striped") || calls[0].Model != "stand-in-model" {
		t.Errorf("the model was not asked about the update with the configured model")
	}
}

func TestPostingARecordAgainStoresNothingAndARevisionReplacesWhatIsRead(t *testing.T) {
	w := start(t, options{})
	rec := client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u1", Text: "First wording about the aardvark rollout.", CreatedAt: at(1, 9)}
	first := w.post(w.osmia, w.work, rec)
	w.distilled(first.Document)

	again := w.post(w.osmia, w.work, rec)
	if again.Stored {
		t.Errorf("posting the same record again stored something: %+v", again)
	}
	rec.Text, rec.UpdatedAt = "Second wording about the pangolin rollout.", at(1, 12)
	revised := w.post(w.osmia, w.work, rec)
	if !revised.Stored || revised.Record == first.Record || revised.Document != first.Document {
		t.Fatalf("the revision answered %+v after %+v, want a new record under the same document", revised, first)
	}
	w.eventually("the revision to be distilled", func() bool {
		doc, err := w.owner.Document(t.Context(), first.Document)
		return err == nil && doc.Record == revised.Record && !doc.Pending
	})
	doc, err := w.owner.Document(t.Context(), first.Document)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(doc.Text, "pangolin") || strings.Contains(doc.Text, "aardvark") {
		t.Errorf("the document's text is %q, want the revision's", doc.Text)
	}
	old, err := w.owner.Record(t.Context(), first.Record)
	if err != nil {
		t.Fatal(err)
	}
	if old.Current || !strings.Contains(string(old.Body), "aardvark") || old.Poster != "osmia" {
		t.Errorf("the first record reads %+v, want an earlier revision osmia posted with its text", old)
	}
	if found, _ := w.owner.Search(t.Context(), client.SearchArgs{Query: "aardvark"}); len(found.Documents) != 0 {
		t.Errorf("search still finds the replaced wording")
	}
}

func TestARecordTheSourceRefusesIsAnsweredWithWhyAndWritesNothing(t *testing.T) {
	w := start(t, options{})
	tests := []struct {
		name string
		body string
		want string
	}{
		{"not JSON", `nope`, "not a JSON object"},
		{"an unknown kind", `{"kind":"memo","project":"p1"}`, "kind must be"},
		{"an unknown field", `{"kind":"project","project":"p1","name":"n","created_at":"2026-03-01T00:00:00Z","colour":"red"}`, "unknown field"},
		{"a field of another kind", `{"kind":"update","project":"p1","update":"u","text":"t","name":"n","created_at":"2026-03-01T00:00:00Z"}`, "name does not belong on a update"},
		{"a decision without a decider", `{"kind":"decision","project":"p1","decision":"d","outcome":"o","created_at":"2026-03-01T00:00:00Z"}`, "decider is required"},
		{"no created_at", `{"kind":"update","project":"p1","update":"u","text":"t"}`, "created_at is required"},
		{"a deletion that says more", `{"kind":"update","project":"p1","update":"u","deleted":true,"text":"t"}`, "a deletion carries only ids"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, body := w.raw(osmiaToken, w.work, tc.body)
			var refusal client.Error
			if err := json.Unmarshal([]byte(body), &refusal); err != nil {
				t.Fatalf("the answer %q is not a refusal: %v", body, err)
			}
			if status != http.StatusBadRequest || refusal.Code != client.CodeInvalid || !strings.Contains(refusal.Message, tc.want) {
				t.Errorf("answered %d %s %q, want 400 invalid_request mentioning %q", status, refusal.Code, refusal.Message, tc.want)
			}
		})
	}
	sources, err := w.owner.Sources(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sources {
		if s.Records != 0 {
			t.Errorf("source %s holds %d records after only refused posts", s.Name, s.Records)
		}
	}
}

func TestAnAgentsDeletionRemovesTheDocumentAndTheOwnersDeletionTakesTheWords(t *testing.T) {
	w := start(t, options{})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindProject, Project: "p1", Name: "Delivery", CreatedAt: at(1, 9)})
	kept := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "kept", Text: "The quokka note stays.", CreatedAt: at(1, 9)})
	gone := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "gone", Text: "The narwhal note is withdrawn.", CreatedAt: at(1, 10)})
	secret := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "secret", Text: "The password is wombat-9000.", CreatedAt: at(1, 11)})
	for _, p := range []client.PostResult{kept, gone, secret} {
		w.distilled(p.Document)
	}

	deletion := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "gone", Deleted: true})
	if !deletion.Stored {
		t.Fatalf("the deletion answered %+v, want it stored", deletion)
	}
	if again := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "gone", Deleted: true}); again.Stored {
		t.Errorf("deleting what is already deleted stored something")
	}
	_, err := w.owner.Document(t.Context(), gone.Document)
	refused(t, err, http.StatusNotFound, client.CodeNotFound)
	if found, _ := w.owner.Search(t.Context(), client.SearchArgs{Query: "narwhal"}); len(found.Documents) != 0 {
		t.Errorf("search still finds the deleted update")
	}
	withdrawn, err := w.owner.Record(t.Context(), gone.Record)
	if err != nil || !strings.Contains(string(withdrawn.Body), "narwhal") {
		t.Errorf("an agent's deletion took the earlier record's words: %s, %v", withdrawn.Body, err)
	}

	_, err = w.osmia.Delete(t.Context(), secret.Document)
	refused(t, err, http.StatusForbidden, client.CodeForbidden)
	deleted, err := w.owner.Delete(t.Context(), secret.Document)
	if err != nil {
		t.Fatal(err)
	}
	if deleted.Records != 1 || deleted.Artifact != "p1:update:secret" {
		t.Errorf("the owner's deletion answered %+v", deleted)
	}
	redacted, err := w.owner.Record(t.Context(), secret.Record)
	if err != nil {
		t.Fatal(err)
	}
	if string(redacted.Body) != "{}" || !redacted.Redacted || redacted.Kind != client.KindUpdate || redacted.OccurredAt.IsZero() {
		t.Errorf("the redacted record reads %+v, want an empty body with its kind and time kept", redacted)
	}
	_, err = w.owner.Document(t.Context(), secret.Document)
	refused(t, err, http.StatusNotFound, client.CodeNotFound)
	if found, _ := w.owner.Search(t.Context(), client.SearchArgs{Query: "wombat-9000"}); len(found.Documents) != 0 {
		t.Errorf("search still finds the secret")
	}
	if _, err := w.owner.Document(t.Context(), kept.Document); err != nil {
		t.Errorf("the untouched update is gone: %v", err)
	}
}
