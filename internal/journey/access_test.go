package journey

import (
	"net/http"
	"testing"

	"github.com/kpenfound/hearsay/client"
)

func TestAnAgentReadsAndPostsOnlyWhereItIsAllowed(t *testing.T) {
	w := start(t, options{})
	w.post(w.osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u1", Text: "The shared okapi plan.", CreatedAt: at(1, 9)})
	secret := w.post(w.kern, w.private, client.Record{Kind: client.KindUpdate, Project: "diary", Update: "u1", Text: "The private okapi diary.", CreatedAt: at(1, 9)})
	privateScope := client.EntityID(w.private, "diary", "")

	found, err := w.osmia.Search(t.Context(), client.SearchArgs{Query: "okapi"})
	if err != nil {
		t.Fatal(err)
	}
	if len(found.Documents) != 1 || found.Documents[0].Entity != client.EntityID(w.work, "p1", "") {
		t.Errorf("osmia's search found %s, want only the shared plan", ids(found.Documents, func(h client.Hit) string { return h.ID }))
	}
	both, err := w.kern.Search(t.Context(), client.SearchArgs{Query: "okapi"})
	if err != nil {
		t.Fatal(err)
	}
	if len(both.Documents) != 2 {
		t.Errorf("kern's search found %d documents, want both", len(both.Documents))
	}

	_, err = w.osmia.Document(t.Context(), secret.Document)
	refused(t, err, http.StatusNotFound, client.CodeNotFound)
	_, err = w.osmia.Record(t.Context(), secret.Record)
	refused(t, err, http.StatusNotFound, client.CodeNotFound)
	_, err = w.osmia.Bundle(t.Context(), privateScope)
	refused(t, err, http.StatusNotFound, client.CodeNotFound)
	_, err = w.osmia.Search(t.Context(), client.SearchArgs{Query: "okapi", Scope: w.private})
	refused(t, err, http.StatusNotFound, client.CodeNotFound)

	_, err = w.osmia.Post(t.Context(), w.private, client.Record{Kind: client.KindUpdate, Project: "diary", Update: "u2", Text: "x", CreatedAt: at(1, 9)})
	refused(t, err, http.StatusForbidden, client.CodeForbidden)
	_, err = w.kern.Post(t.Context(), w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u2", Text: "x", CreatedAt: at(1, 9)})
	refused(t, err, http.StatusForbidden, client.CodeForbidden)
	_, err = w.osmia.Status(t.Context())
	refused(t, err, http.StatusForbidden, client.CodeForbidden)

	stranger := &client.Client{URL: w.url, Token: "a-token-nobody-was-given"}
	_, err = stranger.Search(t.Context(), client.SearchArgs{Query: "okapi"})
	refused(t, err, http.StatusUnauthorized, client.CodeUnauthorized)
	_, err = stranger.Post(t.Context(), w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u3", Text: "x", CreatedAt: at(1, 9)})
	refused(t, err, http.StatusUnauthorized, client.CodeUnauthorized)

	asOsmia := &client.Client{URL: w.url, Token: ownerToken, As: "osmia"}
	seen, err := asOsmia.Search(t.Context(), client.SearchArgs{Query: "okapi"})
	if err != nil {
		t.Fatal(err)
	}
	if len(seen.Documents) != 1 {
		t.Errorf("the owner reading as osmia found %d documents, want osmia's one", len(seen.Documents))
	}
	_, err = (&client.Client{URL: w.url, Token: kernToken, As: "osmia"}).Search(t.Context(), client.SearchArgs{Query: "okapi"})
	refused(t, err, http.StatusForbidden, client.CodeForbidden)

	calls, err := w.osmia.Calls(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range calls {
		if c.OwnerOnly {
			t.Errorf("osmia is offered the owner's call %s", c.Name)
		}
	}
}
