package journey

import (
	"context"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/client"
)

func TestEveryActionReachesTheCollectorWithWhoActedAndNoneOfTheWords(t *testing.T) {
	w := start(t, options{})
	const callerTrace, callerSpan = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
	osmia := &client.Client{URL: w.url, Token: osmiaToken, Name: "osmia/planner",
		Traceparent: func(context.Context) string { return "00-" + callerTrace + "-" + callerSpan + "-01" }}

	posted := w.post(osmia, w.work, client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u1", Text: "The ibex-secret words of the record.", CreatedAt: at(1, 9)})
	w.distilled(posted.Document)
	if _, err := osmia.Search(t.Context(), client.SearchArgs{Query: "ibex-secret", Scope: w.work}); err != nil {
		t.Fatal(err)
	}
	_, _ = osmia.Document(t.Context(), "l1:"+w.private+":nothing")

	var searched, refusedRead *exported
	w.eventually("the spans of the post, both reads and the distillation to reach the collector", func() bool {
		for _, s := range w.collector.named("hearsay.call") {
			switch {
			case s.Attrs["hearsay.call"] == client.CallSearch && s.Attrs["hearsay.actor"] == "osmia":
				searched = &s
			case s.Attrs["hearsay.call"] == client.CallGetL1 && s.Attrs["hearsay.code"] == client.CodeNotFound:
				refusedRead = &s
			}
		}
		return searched != nil && refusedRead != nil && len(w.collector.named("hearsay.post")) == 1 &&
			len(w.collector.named("hearsay.distill")) == 1 && len(w.collector.named("hearsay.completion")) == 1
	})

	post := w.collector.named("hearsay.post")[0]
	if post.Service != "hearsay" || post.Attrs["hearsay.actor"] != "osmia" || post.Attrs["hearsay.source"] != w.work ||
		post.Attrs["hearsay.kind"] != client.KindUpdate || post.Attrs["hearsay.outcome"] != "stored" || post.Attrs["hearsay.client"] != "osmia/planner" {
		t.Errorf("the post span is %+v", post)
	}
	if post.TraceID != callerTrace || post.Parent != callerSpan {
		t.Errorf("the post span is in trace %s under %s, want the caller's trace and span", post.TraceID, post.Parent)
	}
	if searched.Attrs["hearsay.results"] != "1" || searched.Attrs["hearsay.scope"] != w.work ||
		searched.Attrs["hearsay.status"] != "200" || searched.TraceID != callerTrace {
		t.Errorf("the search span is %+v", searched)
	}
	if refusedRead.Attrs["hearsay.status"] != "404" || refusedRead.Attrs["hearsay.actor"] != "osmia" {
		t.Errorf("the refused read's span is %+v", refusedRead)
	}

	distilled, completion := w.collector.named("hearsay.distill")[0], w.collector.named("hearsay.completion")[0]
	if distilled.Attrs["hearsay.outcome"] != "distilled" || distilled.Attrs["hearsay.document"] != posted.Document ||
		distilled.Attrs["hearsay.attempt"] != "1" || distilled.Attrs["hearsay.queue_wait_ms"] == "" {
		t.Errorf("the distill span is %+v", distilled)
	}
	if completion.TraceID != distilled.TraceID || completion.Attrs["hearsay.model"] != "stand-in-model" || completion.Attrs["hearsay.outcome"] != "ok" ||
		completion.Attrs["hearsay.finish_reason"] != "stop" || completion.Attrs["hearsay.context_tokens"] != "8192" ||
		completion.Attrs["hearsay.truncated_chars"] != "0" || completion.Attrs["hearsay.prompt_tokens"] == "0" {
		t.Errorf("the completion span is %+v beside distill trace %s", completion, distilled.TraceID)
	}

	w.collector.mu.Lock()
	defer w.collector.mu.Unlock()
	for _, s := range w.collector.spans {
		for key, value := range s.Attrs {
			if strings.Contains(value, "ibex") || strings.Contains(value, "stand-in summarised") {
				t.Errorf("span %s carries text in %s: %q", s.Name, key, value)
			}
		}
	}
}
