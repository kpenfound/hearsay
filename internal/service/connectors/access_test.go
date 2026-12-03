package connectors_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/agent"
	"github.com/kpenfound/hearsay/internal/connector/discord"
	"github.com/kpenfound/hearsay/internal/connector/drive"
	"github.com/kpenfound/hearsay/internal/connector/github"
	"github.com/kpenfound/hearsay/internal/connector/obsidian"
	"github.com/kpenfound/hearsay/internal/connector/slack"
	"github.com/kpenfound/hearsay/internal/connector/tracker"
	"github.com/kpenfound/hearsay/internal/connector/work"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/principal"
)

func accessRuntime(t *testing.T) (*connector.Runtime, *connector.Recorder) {
	t.Helper()
	people := []principal.Principal{{ID: "kyle", Kind: principal.KindHuman}, {ID: "ann", Kind: principal.KindHuman}, {ID: "kern", Kind: principal.KindAgent, TokenEnv: "ACCESS_KERN"}}
	for name, value := range map[string]string{"ACCESS_KERN": "kern-token", "ACCESS_TOKEN": "sender-token", "ACCESS_SLACK_APP": "xapp-token", "ACCESS_SLACK_BOT": "xoxb-token", "ACCESS_HOOK": "hook-secret"} {
		t.Setenv(name, value)
	}
	sources := []connector.SourceConfig{
		{ID: "sessions", Type: agent.Type, Containers: []string{"*"}},
		{ID: "runs", Type: agent.Type, Containers: []string{"*"}},
		{ID: "plain", Type: tracker.Type, Containers: []string{"ENG"}, Settings: json.RawMessage(`{"access":{"ENG":[{"kind":"group","native_id":"eng"}]}}`), Secrets: map[string]string{"token": "ACCESS_TOKEN"}},
		{ID: "own", Type: tracker.Type, Containers: []string{"ENG"}, Settings: json.RawMessage(`{"access":{"ENG":[{"kind":"public"}]},"ticket_acl":true}`), Secrets: map[string]string{"token": "ACCESS_TOKEN"}},
		{ID: "factory", Type: work.Type, Containers: []string{"*"}, Settings: json.RawMessage(`{"attributors":["kern"]}`)},
		{ID: "owner", Type: work.Type, Containers: []string{"*"}, Settings: json.RawMessage(`{"owner_of":"factory"}`)},
		{ID: "code", Type: github.Type, Containers: []string{"acme/api"}, Secrets: map[string]string{github.SecretToken: "ACCESS_TOKEN", github.SecretWebhook: "ACCESS_HOOK"}},
		{ID: "chat", Type: slack.Type, Containers: []string{"C00000001"}, Settings: json.RawMessage(`{"team":"T00000001"}`), Secrets: map[string]string{slack.SecretAppToken: "ACCESS_SLACK_APP", slack.SecretBotToken: "ACCESS_SLACK_BOT"}},
		{ID: "guild", Type: discord.Type, Containers: []string{"10"}, Settings: json.RawMessage(`{"guild":"1","intents":34305}`), Secrets: map[string]string{discord.SecretToken: "ACCESS_TOKEN"}},
	}
	ids := make([]string, 0, len(sources))
	for _, s := range sources {
		ids = append(ids, s.ID)
	}
	registry := connector.NewRegistry()
	for typ, factory := range map[string]connector.Factory{
		agent.Type: agent.NewFactory(people, nil), tracker.Type: tracker.Factory, github.Type: github.Factory, slack.Type: slack.Factory, discord.Type: discord.Factory,
		work.Type: work.NewFactory(people, ids, nil, work.WithSources(sources)),
	} {
		if err := registry.Register(typ, factory); err != nil {
			t.Fatal(err)
		}
	}
	rec := &connector.Recorder{}
	runtime, err := connector.NewRuntime(t.Context(), connector.RuntimeOptions{Sources: sources, Registry: registry, Sink: rec, Cursors: connector.NewMemoryCursors()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close(t.Context()) })
	return runtime, rec
}

func normalized(source, container, artifact string, change func(*connector.Event)) string {
	ev := connector.Event{Source: source, NativeID: artifact, Kind: connector.KindMessage, Payload: connector.Payload{Artifact: artifact, Container: connector.Container{Kind: connector.ContainerChannel, NativeID: container}},
		ACL: connector.ACL{{Kind: connector.ACLPublic}}}
	if change != nil {
		change(&ev)
	}
	raw, _ := json.Marshal(ev)
	return string(raw)
}

const sent = `"created_at":"2026-09-23T17:00:00Z","updated_at":"2026-09-23T17:01:00Z"`

// TestClaimedAccessIsWhatReplayWrites holds every push source's claim to the
// events replaying the same request emits.
func TestClaimedAccessIsWhatReplayWrites(t *testing.T) {
	const ticket = `{"kind":"ticket","project":"ENG","id":"1","title":"A ticket","author":{"id":"ann"},` + sent
	const comment = `{"kind":"comment","project":"ENG","ticket":"1","id":"c","body":"A comment","author":{"id":"ann"},` + sent + `}`
	const project = `{"kind":"project","project":"P","name":"Project",` + sent
	session := func(kind string) string {
		return `{"on_behalf_of":"kyle","session":"s1","started_at":"2026-09-23T17:00:00Z","time":"2026-09-23T17:01:00Z",` + kind + `}`
	}
	github := `{"events":[` + normalized("code", "acme/api", "acme/api#1", func(ev *connector.Event) {
		ev.Kind, ev.Payload.Title, ev.Payload.Text = connector.KindIssue, "Issue", "Text"
		ev.Payload.Author = &connector.Identity{Source: "code", Kind: connector.IdentityUser, NativeID: "1"}
		ev.Time = ev.Time.AddDate(2000, 0, 0)
	}) + `]}`
	for _, tc := range []struct {
		name, source, kind, caller, body string
		before                           [][2]string
		domain                           string
	}{
		{"session start", "sessions", agent.AcceptanceKind, "kern", session(`"kind":"agent_session","phase":"start"`), nil, "sessions"},
		{"session end", "runs", agent.AcceptanceKind, "kern", session(`"kind":"agent_session","phase":"end"`), nil, "sessions"},
		{"session turn", "sessions", agent.AcceptanceKind, "kern", session(`"kind":"agent_turn","turn":"1","text":"Done."`), nil, "sessions"},
		{"tool call", "sessions", agent.AcceptanceKind, "kern", session(`"kind":"tool_call","call":"1","tool":"read"`), nil, "sessions"},
		{"next action", "sessions", agent.AcceptanceKind, "kern", session(`"kind":"next_action","next":"1","scope":"tracker:own:ENG#1","action":"proceeded"`), nil, "sessions"},
		{"project ticket", "plain", tracker.AcceptanceKind, "plain", ticket + `}`, nil, "source:plain"},
		{"project comment", "plain", tracker.AcceptanceKind, "plain", comment, nil, "source:plain"},
		{"ticket without its own list", "own", tracker.AcceptanceKind, "own", ticket + `}`, nil, "source:own"},
		{"ticket with its own list", "own", tracker.AcceptanceKind, "own", ticket + `,"acl":[{"kind":"identity","native_id":"ann"}]}`, nil, "source:own"},
		{"comment on a ticket with its own list", "own", tracker.AcceptanceKind, "own", comment, [][2]string{{"own", ticket + `,"acl":[{"kind":"identity","native_id":"ann"}]}`}}, "source:own"},
		{"private project", "factory", work.AcceptanceKind, "kern", project + `}`, nil, "work:factory"},
		{"attributed project", "factory", work.AcceptanceKind, "kern", project + `,"author":"kyle"}`, nil, "work:factory"},
		{"project of repositories", "factory", work.AcceptanceKind, "kern", project + `,"repos":[{"source":"plain","project":"ENG"},{"source":"code","project":"acme/api"}]}`, nil, "work:factory"},
		{"project posted again", "factory", work.AcceptanceKind, "kern", project + `,"description":"More."}`, [][2]string{{"factory", project + `}`}}, "work:factory"},
		{"workstream", "factory", work.AcceptanceKind, "kern", `{"kind":"workstream","project":"P","workstream":"W","name":"Stream",` + sent + `}`, [][2]string{{"factory", project + `}`}}, "work:factory"},
		{"update", "factory", work.AcceptanceKind, "kern", `{"kind":"update","project":"P","update":"u","text":"Moved.",` + sent + `}`, [][2]string{{"factory", project + `}`}}, "work:factory"},
		{"document", "factory", work.AcceptanceKind, "kern", `{"kind":"document","project":"P","document":"d","name":"Doc","body":"Text.",` + sent + `}`, [][2]string{{"factory", project + `}`}}, "work:factory"},
		{"owner decision", "owner", work.AcceptanceKind, "kern", `{"kind":"decision","project":"P","decision":"d","outcome":"Do it.","context":"Why.","rationale":"Because.","decider":"owner",` + sent + `}`, [][2]string{{"factory", project + `}`}}, "work:factory"},
		{"signed delivery", "code", "ingest.github", "webhook", github, nil, "source:code"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, rec := accessRuntime(t)
			for _, b := range tc.before {
				caller := "kern"
				if b[0] == "own" {
					caller = "own"
				}
				if out, err := runtime.ReplayAccepted(t.Context(), rec, b[0], caller, []byte(b[1])); err != nil || out.Status != inbox.Committed {
					t.Fatalf("setup = %+v, %v", out, err)
				}
			}
			domain, claims, ok := runtime.AcceptedAccess(tc.source, tc.kind, tc.caller, []byte(tc.body))
			if !ok || domain != tc.domain {
				t.Fatalf("claims = %+v in %q, %t", claims, domain, ok)
			}
			want := map[string]bool{}
			for _, c := range claims {
				acl := c.ACL
				if c.Inherits != nil {
					parent, found, err := rec.CurrentArtifact(t.Context(), c.Inherits.Source, c.Inherits.Artifact)
					if err != nil || !found || parent.Payload.Container.NativeID != c.Inherits.Container {
						t.Fatalf("claim inherits from %+v, which is %+v, %v", c.Inherits, parent, err)
					}
					acl = parent.ACL
				}
				want[written(t, c.Source, c.Container, c.Artifact, acl)] = true
			}
			held := len(rec.Events())
			if out, err := runtime.ReplayAccepted(t.Context(), rec, tc.source, tc.caller, []byte(tc.body)); err != nil || out.Status != inbox.Committed {
				t.Fatalf("replay = %+v, %v", out, err)
			}
			got := rec.Events()[held:]
			if len(got) != len(want) {
				t.Fatalf("replay wrote %d events, claimed %d", len(got), len(want))
			}
			for _, ev := range got {
				if key := written(t, ev.Source, ev.Payload.Container.NativeID, ev.Payload.Artifact, ev.ACL); !want[key] {
					t.Errorf("replay wrote %s, claimed %v", key, want)
				}
			}
		})
	}
}

func written(t *testing.T, source, container, artifact string, acl connector.ACL) string {
	t.Helper()
	raw, err := json.Marshal(acl)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%s %s %s %s", source, container, artifact, raw)
}

func TestRequestsWithoutProvableAccessMakeNoClaim(t *testing.T) {
	for _, tc := range []struct{ name, source, kind, caller, body string }{
		{"unknown source", "nowhere", "ingest.event", "runtime", normalized("nowhere", "C00000001", "C00000001/1", nil)},
		{"another source's event", "chat", "ingest.event", "runtime", normalized("guild", "10", "1", nil)},
		{"tombstone", "chat", "ingest.event", "runtime", normalized("chat", "C00000001", "C00000001/1:tombstone", func(ev *connector.Event) { ev.Kind, ev.Payload.Target = connector.KindTombstone, "C00000001/1" })},
		{"tombstone-based extension", "chat", "ingest.event", "runtime", normalized("chat", "C00000001", "C00000001/1", func(ev *connector.Event) { ev.Kind, ev.Payload.BaseKind = "slack.gone", connector.KindTombstone })},
		{"event without access", "guild", "ingest.event", "runtime", normalized("guild", "10", "1", func(ev *connector.Event) { ev.ACL = nil })},
		{"malformed event", "guild", "ingest.event", "runtime", `{"source":"guild","acl":"public"}`},
		{"ticket deletion", "own", tracker.AcceptanceKind, "own", `{"kind":"ticket","project":"ENG","id":"1","deleted":true}`},
		{"unlisted project", "own", tracker.AcceptanceKind, "own", `{"kind":"ticket","project":"OPS","id":"1","title":"T","author":{"id":"a"},` + sent + `}`},
		{"list on a source that takes none", "plain", tracker.AcceptanceKind, "plain", `{"kind":"ticket","project":"ENG","id":"1","title":"T","author":{"id":"a"},"acl":[{"kind":"public"}],` + sent + `}`},
		{"unknown field", "plain", tracker.AcceptanceKind, "plain", `{"kind":"ticket","project":"ENG","id":"1","title":"T","additive":true,"author":{"id":"a"},` + sent + `}`},
		{"work deletion", "factory", work.AcceptanceKind, "kern", `{"kind":"project","project":"P","deleted":true}`},
		{"poster that may not post", "factory", work.AcceptanceKind, "ann", `{"kind":"project","project":"P","name":"Project",` + sent + `}`},
		{"session for someone unknown", "sessions", agent.AcceptanceKind, "kern", `{"on_behalf_of":"nobody","session":"s","kind":"agent_session","phase":"start","started_at":"2026-09-23T17:00:00Z","time":"2026-09-23T17:00:00Z"}`},
		{"delivery owing a re-sync", "code", "ingest.github", "webhook", `{"resync":"acme/api","recorded":true}`},
		{"delivery from another caller", "code", "ingest.github", "kern", `{"events":[]}`},
		{"request kind the source does not take", "chat", agent.AcceptanceKind, "kern", `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, _ := accessRuntime(t)
			if domain, claims, ok := runtime.AcceptedAccess(tc.source, tc.kind, tc.caller, []byte(tc.body)); ok {
				t.Fatalf("claims = %+v in %q", claims, domain)
			}
		})
	}
}

// TestSourcesAcceptingBetweenWindowsMakeClaims inventories the connectors: one
// that accepts between windows either claims its access or is left out on purpose.
func TestSourcesAcceptingBetweenWindowsMakeClaims(t *testing.T) {
	runtime, _ := accessRuntime(t)
	domains := map[string]connector.AccessDomain{}
	for _, d := range runtime.AccessDomains() {
		for _, source := range d.Sources {
			domains[source] = d
		}
	}
	for source, want := range map[string]struct {
		domain string
		placed bool
	}{
		"sessions": {"sessions", false}, "runs": {"sessions", false}, "plain": {"source:plain", true}, "own": {"source:own", true},
		"factory": {"work:factory", true}, "owner": {"work:factory", true}, "code": {"source:code", true}, "chat": {"source:chat", true}, "guild": {"source:guild", false},
	} {
		if d := domains[source]; d.Name != want.domain || d.Placed != want.placed {
			t.Errorf("source %s is proven in %+v, want %+v", source, d, want)
		}
	}
	for name, c := range map[string]connector.Connector{"drive": (*drive.Connector)(nil), "obsidian": (*obsidian.Connector)(nil)} {
		source, ok := c.(connector.AuthoritativeSource)
		if _, claims := c.(connector.AccessClaimer); claims || !ok || !source.RequiresAuthority() {
			t.Errorf("%s accepts outside windows or claims access", name)
		}
	}
}
