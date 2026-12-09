package journey

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/distill"
)

func TestAFailedAnswerIsTriedAgainAndADocumentThatKeepsFailingIsReportedNotStored(t *testing.T) {
	w := start(t, options{attempts: 3})
	var flaky atomic.Int32
	w.model.on(func(call modelCall) reply {
		switch {
		case strings.Contains(call.user(), "hopeless"):
			return reply{status: http.StatusInternalServerError}
		case flaky.Add(1) == 1:
			return reply{content: "Sure! Here is the summary you asked for."}
		case flaky.Load() == 2:
			return reply{content: `{"summary":"cut`, finish: "length"}
		}
		return answer("The third answer was a good one.", "")
	})
	recovered := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "flaky", Text: "A record the model fumbles twice.", CreatedAt: at(1, 9)})
	doc := w.distilled(recovered.Document)
	if doc.Summary != "The third answer was a good one." || doc.Distillation.Attempts != 3 {
		t.Errorf("the recovered document holds %q after %d attempts, want the third answer", doc.Summary, doc.Distillation.Attempts)
	}

	lost := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "lost", Text: "A hopeless record about the axolotl.", CreatedAt: at(1, 10)})
	var st client.Status
	w.eventually("the distiller to give up on the hopeless record", func() bool {
		var err error
		st, err = w.owner.Status(t.Context())
		return err == nil && len(st.Failed) == 1
	})
	if st.Failed[0].Document != lost.Document || st.Failed[0].Attempts != 3 || st.Failed[0].Reason != "http_error" || st.Distill.Failed != 1 {
		t.Errorf("status reports %+v, want the hopeless record given up on after three HTTP errors", st.Failed)
	}
	undistilled, err := w.owner.Document(t.Context(), lost.Document)
	if err != nil {
		t.Fatal(err)
	}
	if undistilled.Summary != "" || undistilled.Distillation != nil || !undistilled.Pending {
		t.Errorf("the hopeless document holds %+v, want no summary and still waiting", undistilled)
	}
	found, err := w.owner.Search(t.Context(), client.SearchArgs{Query: "axolotl"})
	if err != nil || len(found.Documents) != 1 {
		t.Errorf("an undistilled document is not found by its own words: %v, %v", found.Documents, err)
	}
}

func TestARecordLongerThanTheModelsContextIsCutToFitAndSaysSo(t *testing.T) {
	w := start(t, options{contextTokens: 2048})
	body := strings.Repeat("The capybara ledger has another line. ", 400)
	posted := w.post(w.osmia, w.work, client.Record{Kind: client.KindDocument, Project: "p1", Document: "ledger", Name: "Ledger", Body: body, CreatedAt: at(1, 9)})
	doc := w.distilled(posted.Document)

	budget := distill.Budget(2048, 1024)
	calls := w.model.received()
	if len(calls) != 1 || len(calls[0].user()) > budget {
		t.Fatalf("the model was sent %d characters in %d calls, want one call within the budget of %d", len(calls[0].user()), len(calls), budget)
	}
	if !strings.Contains(calls[0].user(), "left out") {
		t.Errorf("the model was not told the record was cut")
	}
	by := doc.Distillation
	if by.InputChars != len(body) || by.TruncatedChars <= 0 || by.TruncatedChars >= len(body) || by.ContextTokens != 2048 {
		t.Errorf("the distillation records %d input and %d truncated characters at %d context tokens", by.InputChars, by.TruncatedChars, by.ContextTokens)
	}
	if doc.Text != body {
		t.Errorf("the document's own text was cut too")
	}
}

func TestRedistillRunsAgainOnlyTheDocumentsTheNamedModelProduced(t *testing.T) {
	w := start(t, options{})
	var serving atomic.Value
	serving.Store("old-model")
	w.model.on(func(modelCall) reply {
		out := answer("Summarised by "+serving.Load().(string)+".", "")
		out.model = serving.Load().(string)
		return out
	})
	first := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "a", Text: "First.", CreatedAt: at(1, 9)})
	second := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "b", Text: "Second.", CreatedAt: at(1, 10)})
	w.distilled(first.Document)
	w.distilled(second.Document)
	serving.Store("new-model")
	third := w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "c", Text: "Third.", CreatedAt: at(1, 11)})
	w.distilled(third.Document)

	old, err := w.owner.Documents(t.Context(), client.ListArgs{Model: "old-model"})
	if err != nil {
		t.Fatal(err)
	}
	if len(old.Documents) != 2 {
		t.Fatalf("%d documents are listed for the old model, want the first two", len(old.Documents))
	}
	before := len(w.model.received())
	queued, err := w.owner.Redistill(t.Context(), client.RedistillArgs{Model: "old-model"})
	if err != nil {
		t.Fatal(err)
	}
	if queued.Documents != 2 {
		t.Errorf("redistill queued %d documents, want the old model's two", queued.Documents)
	}
	w.eventually("the old model's documents to be distilled by the new one", func() bool {
		left, err := w.owner.Documents(t.Context(), client.ListArgs{Model: "old-model"})
		return err == nil && len(left.Documents) == 0
	})
	doc, err := w.owner.Document(t.Context(), first.Document)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Summary != "Summarised by new-model." || doc.Distillation.Model != "new-model" {
		t.Errorf("the first document now holds %q by %s", doc.Summary, doc.Distillation.Model)
	}
	if asked := len(w.model.received()) - before; asked != 2 {
		t.Errorf("the model was asked %d more times, want only the two redistilled documents", asked)
	}
}
