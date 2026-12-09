package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
)

func write(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTheDocumentedExampleLoads(t *testing.T) {
	doc, err := os.ReadFile("../../docs/config.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, found := strings.Cut(string(doc), "```toml\n")
	example, _, closed := strings.Cut(rest, "```")
	if !found || !closed {
		t.Fatal("docs/config.md has no toml example")
	}
	cfg, err := config.Load(write(t, example))
	if err != nil {
		t.Fatalf("the example in docs/config.md does not load: %v", err)
	}
	if cfg.Distill.ContextTokens != 16384 || cfg.Distill.Quiet.D() != 30*time.Second || cfg.Distill.Attempts != 5 ||
		len(cfg.Sources) != 2 || len(cfg.Agents["kern"].Reads) != 2 || cfg.Listen.Tailnet != "hearsay" {
		t.Errorf("the example loaded as %+v", cfg)
	}
	if strings.HasPrefix(cfg.Listen.TailnetDir, "~") || !strings.HasSuffix(cfg.Listen.TailnetDir, "/.local/state/hearsay/tailnet") {
		t.Errorf("tailnet_dir loaded as %q, want it under the home directory", cfg.Listen.TailnetDir)
	}
}

func TestLoadSaysWhatIsWrong(t *testing.T) {
	const sources = "[sources.work]\nkind = \"work\"\n"
	tests := []struct {
		name string
		body string
		want string
	}{
		{"an unknown key", "[listen]\nport = 1\n", "unknown keys: listen.port"},
		{"a source of an unknown kind", "[sources.chat]\nkind = \"slack\"\n", `kind "slack" is not "work"`},
		{"an agent reading a source that is not configured", sources + "[agents.a]\ntoken_env = \"A\"\nreads = [\"other\"]\n", `"other" is not a configured source`},
		{"an agent without a token variable", sources + "[agents.a]\nreads = [\"work\"]\n", "token_env"},
		{"two callers sharing a token variable", "[agents.a]\ntoken_env = \"HEARSAY_OWNER_TOKEN\"\n", "is also the owner's"},
		{"an agent named owner", "[agents.owner]\ntoken_env = \"A\"\n", `not "owner"`},
		{"a model without a url", "[distill]\nmodel = \"m\"\n", "url and model come together"},
		{"an answer larger than the context", "[distill]\ncontext_tokens = 2048\nmax_tokens = 4096\n", "below context_tokens"},
		{"a tailnet name without its state directory", "[listen]\ntailnet = \"hearsay\"\n", "needs listen.tailnet_dir"},
		{"a duration that is not one", "[distill]\nquiet = \"soon\"\n", "quiet"},
		{"a collector that is not a URL", "[telemetry]\nendpoint = \"collector:4318\"\n", "telemetry.endpoint"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Load(write(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Load() = %v, want an error mentioning %q", err, tc.want)
			}
		})
	}
}

func TestTokensComeFromTheEnvironmentAndAreNeverShared(t *testing.T) {
	cfg, err := config.Load(write(t, "[sources.work]\nkind = \"work\"\n[agents.a]\ntoken_env = \"A_TOKEN\"\n[agents.b]\ntoken_env = \"B_TOKEN\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	env := func(values map[string]string) func(string) (string, bool) {
		return func(key string) (string, bool) { v, ok := values[key]; return v, ok }
	}
	tests := []struct {
		name   string
		values map[string]string
		want   string
	}{
		{"every token set", map[string]string{"HEARSAY_OWNER_TOKEN": "owner-0123456789ab", "A_TOKEN": "agent-a-0123456789", "B_TOKEN": "agent-b-0123456789"}, ""},
		{"an agent's token unset", map[string]string{"HEARSAY_OWNER_TOKEN": "owner-0123456789ab", "A_TOKEN": "agent-a-0123456789"}, "b: B_TOKEN is unset"},
		{"a short token", map[string]string{"HEARSAY_OWNER_TOKEN": "short", "A_TOKEN": "agent-a-0123456789", "B_TOKEN": "agent-b-0123456789"}, "owner: HEARSAY_OWNER_TOKEN"},
		{"two agents with one token", map[string]string{"HEARSAY_OWNER_TOKEN": "owner-0123456789ab", "A_TOKEN": "the-same-0123456789", "B_TOKEN": "the-same-0123456789"}, "a and b share a token"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tokens, err := cfg.Tokens(env(tc.values))
			switch {
			case tc.want == "" && (err != nil || len(tokens) != 3):
				t.Fatalf("Tokens() = %v, %v, want the three callers' tokens", tokens, err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("Tokens() = %v, want an error mentioning %q", err, tc.want)
			}
		})
	}
}
