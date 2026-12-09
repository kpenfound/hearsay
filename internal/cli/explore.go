package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/kpenfound/hearsay/client"
)

type explorer struct {
	in     Invocation
	fs     *flag.FlagSet
	asJSON *bool
	as     *string
	url    *string
}

func explore(in Invocation, name string) *explorer {
	fs := newFlags(in, name)
	return &explorer{
		in: in, fs: fs,
		asJSON: fs.Bool("json", false, "print the API's own JSON answer"),
		as:     fs.String("as", "", "read as this agent would"),
		url:    fs.String("url", in.env("HEARSAY_URL", "http://127.0.0.1:8080"), "the API's base URL"),
	}
}

func (e *explorer) client(command string) (*client.Client, error) {
	token, ok := e.in.Getenv("HEARSAY_OWNER_TOKEN")
	if !ok || token == "" {
		return nil, errors.New("HEARSAY_OWNER_TOKEN is not set: the exploring commands call the API as the owner")
	}
	return &client.Client{URL: *e.url, Token: token, As: *e.as, Name: "cli/" + command}, nil
}

func (e *explorer) print(v any, table func(io.Writer) error) error {
	if *e.asJSON {
		body, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return fmt.Errorf("encoding the answer: %w", err)
		}
		_, err = fmt.Fprintln(e.in.Stdout, string(body))
		return err
	}
	return table(e.in.Stdout)
}

func table(w io.Writer, header string, rows func(tw *tabwriter.Writer)) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, header)
	rows(tw)
	return tw.Flush()
}

func stamp(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("2006-01-02 15:04Z")
}

func stampPtr(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return stamp(*t)
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func oneLine(s string, runes int) string {
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= runes {
		return s
	}
	return string([]rune(s)[:runes-1]) + "…"
}

func scopeArg(positional []string) (string, error) {
	if len(positional) > 1 {
		return "", errors.New("expected at most one scope: a source name or an entity id")
	}
	if len(positional) == 1 {
		return positional[0], nil
	}
	return "", nil
}

func runStatus(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "status")
	if positional, err := parse(e.fs, args); err != nil {
		return err
	} else if err := exactly(positional, 0, "no arguments"); err != nil {
		return err
	}
	c, err := e.client("status")
	if err != nil {
		return err
	}
	st, err := c.Status(ctx)
	if err != nil {
		return err
	}
	return e.print(st, func(w io.Writer) error {
		model := "none configured"
		if st.Distill.Model != "" {
			model = fmt.Sprintf("%s at %s, %d context tokens", st.Distill.Model, st.Distill.Endpoint, st.Distill.ContextTokens)
		}
		fmt.Fprintf(w, "Version:  %s\nModel:    %s\nQueue:    %d waiting, %d gave up, oldest waiting since %s\n\n",
			st.Version, model, st.Distill.Pending, st.Distill.Failed, stampPtr(st.Distill.OldestPending))
		if err := sourcesTable(w, st.Sources); err != nil {
			return err
		}
		if len(st.Failed) == 0 {
			return nil
		}
		fmt.Fprintln(w)
		return table(w, "GAVE UP ON\tATTEMPTS\tREASON", func(tw *tabwriter.Writer) {
			for _, f := range st.Failed {
				fmt.Fprintf(tw, "%s\t%d\t%s\n", f.Document, f.Attempts, f.Reason)
			}
		})
	})
}

func sourcesTable(w io.Writer, sources []client.SourceStatus) error {
	return table(w, "SOURCE\tKIND\tRECORDS\tDOCUMENTS\tDECISIONS\tWAITING\tGAVE UP\tLAST ACTIVITY", func(tw *tabwriter.Writer) {
		for _, s := range sources {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n", s.Name, s.Kind, s.Records, s.Documents, s.Decisions, s.Pending, s.Failed, stampPtr(s.LastActivity))
		}
	})
}

func runSources(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "sources")
	if positional, err := parse(e.fs, args); err != nil {
		return err
	} else if err := exactly(positional, 0, "no arguments"); err != nil {
		return err
	}
	c, err := e.client("sources")
	if err != nil {
		return err
	}
	sources, err := c.Sources(ctx)
	if err != nil {
		return err
	}
	return e.print(sources, func(w io.Writer) error { return sourcesTable(w, sources) })
}

func runEntities(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "entities")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	scope, err := scopeArg(positional)
	if err != nil {
		return err
	}
	c, err := e.client("entities")
	if err != nil {
		return err
	}
	entities, err := c.Entities(ctx, scope)
	if err != nil {
		return err
	}
	return e.print(entities, func(w io.Writer) error {
		return table(w, "ENTITY\tKIND\tSTATE\tDOCUMENTS\tDECISIONS\tUPDATED\tNAME", func(tw *tabwriter.Writer) {
			for _, en := range entities {
				indent := ""
				if en.Parent != "" {
					indent = "  "
				}
				fmt.Fprintf(tw, "%s%s\t%s\t%s\t%d\t%d\t%s\t%s\n", indent, en.ID, en.Kind, dash(en.State), en.Documents, en.Decisions, stamp(en.UpdatedAt), oneLine(en.Name, 60))
			}
		})
	})
}

func runDocs(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "docs")
	var list client.ListArgs
	e.fs.StringVar(&list.Scope, "scope", "", "a source name or an entity id")
	e.fs.StringVar(&list.Kind, "kind", "", "project, workstream, update, document or decision")
	e.fs.StringVar(&list.Model, "model", "", "only documents this model distilled")
	e.fs.IntVar(&list.Limit, "limit", 20, "the most documents to list")
	if positional, err := parse(e.fs, args); err != nil {
		return err
	} else if err := exactly(positional, 0, "flags only; name a scope with --scope"); err != nil {
		return err
	}
	c, err := e.client("docs")
	if err != nil {
		return err
	}
	listing, err := c.Documents(ctx, list)
	if err != nil {
		return err
	}
	return e.print(listing, func(w io.Writer) error {
		if err := table(w, "DOCUMENT\tKIND\tUPDATED\tMODEL\tLINE", func(tw *tabwriter.Writer) {
			for _, d := range listing.Documents {
				model := dash(d.Model)
				if d.Pending {
					model = "waiting"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", d.ID, d.Kind, stamp(d.UpdatedAt), model, oneLine(d.Line, 80))
			}
		}); err != nil {
			return err
		}
		if listing.Truncated {
			fmt.Fprintln(w, "\nMore documents match; raise --limit or narrow the scope.")
		}
		return nil
	})
}

func section(w io.Writer, heading, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	fmt.Fprintf(w, "\n%s\n", heading)
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		fmt.Fprintf(w, "  %s\n", line)
	}
}

func runDoc(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "doc")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "one document id"); err != nil {
		return err
	}
	c, err := e.client("doc")
	if err != nil {
		return err
	}
	doc, err := c.Document(ctx, positional[0])
	if err != nil {
		return err
	}
	return e.print(doc, func(w io.Writer) error {
		fmt.Fprintf(w, "%s\n\nKind:       %s\nEntity:     %s\nTitle:      %s\nCreated:    %s\nUpdated:    %s\nRecord:     %s\n",
			doc.ID, doc.Kind, doc.Entity, doc.Title, stamp(doc.CreatedAt), stamp(doc.UpdatedAt), doc.Record)
		if doc.Author != "" {
			fmt.Fprintf(w, "Author:     %s\n", doc.Author)
		}
		if doc.URL != "" {
			fmt.Fprintf(w, "URL:        %s\n", doc.URL)
		}
		switch d := doc.Distillation; {
		case d != nil:
			fmt.Fprintf(w, "Distilled:  %s by %s at %s, prompt %s\n            attempt %d, %d ms, %d prompt and %d completion tokens of %d context\n            %d characters of input, %d left out\n",
				stamp(d.At), d.Model, d.Endpoint, d.PromptVersion, d.Attempts, d.DurationMS, d.PromptTokens, d.CompletionTokens, d.ContextTokens,
				d.InputChars, d.TruncatedChars)
			if doc.Pending {
				fmt.Fprintln(w, "            revised since; waiting for the model again")
			}
		case doc.Pending:
			fmt.Fprintln(w, "Distilled:  waiting for the model")
		default:
			fmt.Fprintln(w, "Distilled:  no model; built from the record's own fields")
		}
		section(w, "Summary", doc.Summary)
		section(w, "Outcome", doc.Outcome)
		if len(doc.OpenQuestions) > 0 {
			section(w, "Open questions", "- "+strings.Join(doc.OpenQuestions, "\n- "))
		}
		section(w, "Text", doc.Text)
		return nil
	})
}

func runRecord(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "record")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "one record id"); err != nil {
		return err
	}
	c, err := e.client("record")
	if err != nil {
		return err
	}
	rec, err := c.Record(ctx, positional[0])
	if err != nil {
		return err
	}
	return e.print(rec, func(w io.Writer) error {
		state := "an earlier revision"
		switch {
		case rec.Redacted:
			state = "deleted by the owner"
		case rec.Deleted:
			state = "a deletion"
		case rec.Current:
			state = "current"
		}
		fmt.Fprintf(w, "%s\n\nSource:    %s\nArtifact:  %s\nKind:      %s\nPoster:    %s\nState:     %s\nOccurred:  %s\nReceived:  %s\n",
			rec.ID, rec.Source, rec.Artifact, rec.Kind, rec.Poster, state, stamp(rec.OccurredAt), stamp(rec.ReceivedAt))
		var pretty map[string]any
		if json.Unmarshal(rec.Body, &pretty) == nil && len(pretty) > 0 {
			body, err := json.MarshalIndent(pretty, "", "  ")
			if err != nil {
				return fmt.Errorf("encoding the record body: %w", err)
			}
			section(w, "Body", string(body))
		}
		return nil
	})
}

func decisionsTable(w io.Writer, decisions []client.Decision) error {
	return table(w, "DECISION\tSTATUS\tDECIDER\tPOSTER\tDECIDED\tDOCUMENT\tOUTCOME", func(tw *tabwriter.Writer) {
		for _, d := range decisions {
			status := d.Status
			if d.SupersededBy != "" {
				status += " by " + d.SupersededBy
			}
			if d.Inherited {
				status += ", inherited"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", d.ID, status, d.Decider, d.Poster, stamp(d.DecidedAt), d.Document, oneLine(d.Outcome, 70))
		}
	})
}

func runDecisions(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "decisions")
	var list client.ListArgs
	e.fs.StringVar(&list.Scope, "scope", "", "a source name or an entity id")
	e.fs.IntVar(&list.Limit, "limit", 20, "the most decisions to list")
	if positional, err := parse(e.fs, args); err != nil {
		return err
	} else if err := exactly(positional, 0, "flags only; name a scope with --scope"); err != nil {
		return err
	}
	c, err := e.client("decisions")
	if err != nil {
		return err
	}
	decisions, err := c.Decisions(ctx, list)
	if err != nil {
		return err
	}
	return e.print(decisions, func(w io.Writer) error { return decisionsTable(w, decisions) })
}

func runHistory(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "history")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "the document id of a decision"); err != nil {
		return err
	}
	c, err := e.client("history")
	if err != nil {
		return err
	}
	history, err := c.DecisionHistory(ctx, positional[0])
	if err != nil {
		return err
	}
	return e.print(history, func(w io.Writer) error { return decisionsTable(w, history.Decisions) })
}

func runSearch(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "search")
	var search client.SearchArgs
	var since, until string
	e.fs.StringVar(&search.Scope, "scope", "", "a source name or an entity id")
	e.fs.IntVar(&search.Limit, "limit", 10, "the most documents to return")
	e.fs.StringVar(&since, "since", "", "only documents active at or after this RFC 3339 time")
	e.fs.StringVar(&until, "until", "", "only documents created before this RFC 3339 time")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if len(positional) == 0 {
		return errors.New("expected a query")
	}
	search.Query = strings.Join(positional, " ")
	for _, bound := range []struct {
		name  string
		value string
		into  **time.Time
	}{{"--since", since, &search.Since}, {"--until", until, &search.Until}} {
		if bound.value == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, bound.value)
		if err != nil {
			return fmt.Errorf("%s is not an RFC 3339 time", bound.name)
		}
		*bound.into = &t
	}
	c, err := e.client("search")
	if err != nil {
		return err
	}
	result, err := c.Search(ctx, search)
	if err != nil {
		return err
	}
	return e.print(result, func(w io.Writer) error {
		if err := table(w, "SCORE\tDOCUMENT\tKIND\tUPDATED\tLINE", func(tw *tabwriter.Writer) {
			for _, h := range result.Documents {
				fmt.Fprintf(tw, "%.3f\t%s\t%s\t%s\t%s\n", h.Score, h.ID, h.Kind, stamp(h.UpdatedAt), oneLine(h.Line, 80))
			}
		}); err != nil {
			return err
		}
		if result.Truncated {
			fmt.Fprintln(w, "\nMore documents match; raise --limit or narrow the query.")
		}
		return nil
	})
}

func runBundle(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "bundle")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "one scope: a source name or an entity id"); err != nil {
		return err
	}
	c, err := e.client("bundle")
	if err != nil {
		return err
	}
	b, err := c.Bundle(ctx, positional[0])
	if err != nil {
		return err
	}
	return e.print(b, func(w io.Writer) error {
		fmt.Fprintf(w, "Bundle for %s\n\nEntities\n", b.Scope.ID)
		for _, en := range b.Scope.Entities {
			fmt.Fprintf(w, "  %s  %s  %s\n", en.ID, dash(en.State), oneLine(en.Name, 70))
		}
		fmt.Fprintln(w, "\nDecisions")
		for _, d := range b.Decisions {
			inherited := ""
			if d.Inherited {
				inherited = " (inherited)"
			}
			fmt.Fprintf(w, "  %s  %s, decided by %s%s\n    %s\n", d.Document, stamp(d.DecidedAt), d.Decider, inherited, oneLine(d.Outcome, 100))
		}
		fmt.Fprintln(w, "\nRecent")
		for _, it := range b.Recent {
			fmt.Fprintf(w, "  %s  %s  %s\n    %s\n", it.ID, it.Kind, stamp(it.UpdatedAt), oneLine(it.Line, 100))
		}
		fmt.Fprintln(w, "\nOpen questions")
		for _, q := range b.OpenQuestions {
			fmt.Fprintf(w, "  %s\n    %s\n", oneLine(q.Line, 100), q.Document)
		}
		return nil
	})
}

func runDelete(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "delete")
	yes := e.fs.Bool("yes", false, "confirm the deletion")
	positional, err := parse(e.fs, args)
	if err != nil {
		return err
	}
	if err := exactly(positional, 1, "one document or record id"); err != nil {
		return err
	}
	if *e.as != "" {
		return errors.New("a deletion is the owner's own; drop --as")
	}
	if !*yes {
		return fmt.Errorf("deleting %s removes every record of its artifact and everything derived from them; pass --yes to do it", positional[0])
	}
	c, err := e.client("delete")
	if err != nil {
		return err
	}
	deleted, err := c.Delete(ctx, positional[0])
	if err != nil {
		return err
	}
	return e.print(deleted, func(w io.Writer) error {
		_, err := fmt.Fprintf(w, "Deleted %s in %s: %d records redacted, their ids, times and kinds kept.\n", deleted.Artifact, deleted.Source, deleted.Records)
		return err
	})
}

func runRedistill(ctx context.Context, in Invocation, args []string) error {
	e := explore(in, "redistill")
	var redo client.RedistillArgs
	e.fs.StringVar(&redo.Model, "model", "", "only documents this model distilled")
	e.fs.StringVar(&redo.PromptVersion, "prompt-version", "", "only documents this prompt version produced")
	if positional, err := parse(e.fs, args); err != nil {
		return err
	} else if err := exactly(positional, 0, "flags only"); err != nil {
		return err
	}
	c, err := e.client("redistill")
	if err != nil {
		return err
	}
	out, err := c.Redistill(ctx, redo)
	if err != nil {
		return err
	}
	return e.print(out, func(w io.Writer) error {
		_, err := fmt.Fprintf(w, "Queued %d documents to be distilled again.\n", out.Documents)
		return err
	})
}
