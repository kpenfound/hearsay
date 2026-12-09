// Package config reads Hearsay's one configuration file, config.toml.
//
// The file names environment variables for every secret and never holds one.
// It is read once, at startup.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// Config is config.toml.
type Config struct {
	Listen    Listen            `toml:"listen"`
	Database  Database          `toml:"database"`
	Distill   Distill           `toml:"distill"`
	Telemetry Telemetry         `toml:"telemetry"`
	Owner     Owner             `toml:"owner"`
	Sources   map[string]Source `toml:"sources"`
	Agents    map[string]Agent  `toml:"agents"`
}

// Listen is where the API serves reads and hooks.
type Listen struct {
	// API is the address of the service's own listener.
	API string `toml:"api"`
	// Tailnet, when set, is the hostname the API also serves as on the
	// owner's tailnet, through an embedded node whose state is in TailnetDir.
	Tailnet     string `toml:"tailnet"`
	TailnetDir  string `toml:"tailnet_dir"`
	TailnetHTTP bool   `toml:"tailnet_http"`
}

// Database names the variable holding the Postgres URL.
type Database struct {
	URLEnv string `toml:"url_env"`
}

// Distill is the completions endpoint the distiller calls and how it paces
// its work. URL is the base of an OpenAI-compatible API, such as
// http://host:11434/v1.
type Distill struct {
	URL       string `toml:"url"`
	Model     string `toml:"model"`
	APIKeyEnv string `toml:"api_key_env"`
	// ContextTokens is the context length the endpoint serves the model with.
	// The distiller sizes its input to it and cannot change it.
	ContextTokens int `toml:"context_tokens"`
	// MaxTokens bounds one answer.
	MaxTokens int `toml:"max_tokens"`
	// Reasoning is sent as reasoning_effort when set, such as "none" for a
	// model that would otherwise think before answering.
	Reasoning string `toml:"reasoning"`
	// Quiet is how long a document must go unchanged before it is distilled,
	// and MaxDelay the longest a changing document waits.
	Quiet    Duration `toml:"quiet"`
	MaxDelay Duration `toml:"max_delay"`
	// Timeout bounds one model call, Poll is how often the queue is read and
	// Attempts how many times one document is tried.
	Timeout  Duration `toml:"timeout"`
	Poll     Duration `toml:"poll"`
	Attempts int      `toml:"attempts"`
}

// Telemetry is the OTLP/HTTP collector spans are sent to. Empty sends none.
type Telemetry struct {
	Endpoint string `toml:"endpoint"`
}

// Owner names the variable holding the owner's token.
type Owner struct {
	TokenEnv string `toml:"token_env"`
}

// Source is one place agents post records to.
type Source struct {
	Kind string `toml:"kind"`
}

// KindWork is the one kind of source: projects, workstreams, updates,
// documents and decisions.
const KindWork = "work"

// Agent is one caller: the variable holding its token, the sources it may
// read and the sources it may post to.
type Agent struct {
	TokenEnv string   `toml:"token_env"`
	Reads    []string `toml:"reads"`
	Posts    []string `toml:"posts"`
}

// Duration is a time.Duration written as a string such as "30s".
type Duration time.Duration

// UnmarshalText parses a Go duration.
func (d *Duration) UnmarshalText(text []byte) error {
	v, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	if v < 0 {
		return errors.New("a duration cannot be negative")
	}
	*d = Duration(v)
	return nil
}

// D returns the duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Default is the configuration an empty file gives.
func Default() Config {
	return Config{
		Listen:   Listen{API: "127.0.0.1:8080"},
		Database: Database{URLEnv: "HEARSAY_DATABASE_URL"},
		Distill: Distill{
			ContextTokens: 8192, MaxTokens: 1024, Attempts: 5,
			Quiet: Duration(30 * time.Second), MaxDelay: Duration(5 * time.Minute),
			Timeout: Duration(5 * time.Minute), Poll: Duration(2 * time.Second),
		},
		Owner: Owner{TokenEnv: "HEARSAY_OWNER_TOKEN"},
	}
}

// Load reads and validates the file at path. A key the schema does not have
// is an error, so a typo fails at startup.
func Load(path string) (Config, error) {
	cfg := Default()
	meta, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		return Config{}, fmt.Errorf("reading %s: %w", path, err)
	}
	if extra := meta.Undecoded(); len(extra) > 0 {
		keys := make([]string, len(extra))
		for i, k := range extra {
			keys[i] = k.String()
		}
		return Config{}, fmt.Errorf("reading %s: unknown keys: %s", path, strings.Join(keys, ", "))
	}
	if strings.HasPrefix(cfg.Listen.TailnetDir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return Config{}, fmt.Errorf("expanding listen.tailnet_dir: %w", err)
		}
		cfg.Listen.TailnetDir = filepath.Join(home, cfg.Listen.TailnetDir[2:])
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

var (
	namePattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	envPattern     = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
	tailnetPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
)

// Validate reports everything wrong with the configuration that can be known
// without the environment.
func (c Config) Validate() error {
	var problems []error
	fail := func(format string, args ...any) { problems = append(problems, fmt.Errorf(format, args...)) }

	if c.Listen.API == "" {
		fail("listen.api is empty")
	}
	if c.Listen.Tailnet != "" {
		if !tailnetPattern.MatchString(c.Listen.Tailnet) {
			fail("listen.tailnet %q is not one DNS label of lowercase letters, digits and hyphens", c.Listen.Tailnet)
		}
		if c.Listen.TailnetDir == "" {
			fail("listen.tailnet needs listen.tailnet_dir: the node's state has to persist")
		}
	}
	if !envPattern.MatchString(c.Database.URLEnv) {
		fail("database.url_env %q is not an environment variable name", c.Database.URLEnv)
	}
	if !envPattern.MatchString(c.Owner.TokenEnv) {
		fail("owner.token_env %q is not an environment variable name", c.Owner.TokenEnv)
	}
	for _, problem := range c.Distill.problems() {
		fail("distill: %s", problem)
	}
	if c.Telemetry.Endpoint != "" && !httpURL(c.Telemetry.Endpoint) {
		fail("telemetry.endpoint %q is not an absolute http or https URL", c.Telemetry.Endpoint)
	}
	for _, name := range c.SourceNames() {
		if !namePattern.MatchString(name) {
			fail("source %q: a name is lowercase letters, digits, - and _", name)
		}
		if kind := c.Sources[name].Kind; kind != KindWork {
			fail("source %q: kind %q is not %q", name, kind, KindWork)
		}
	}
	envs := map[string]string{c.Owner.TokenEnv: "the owner"}
	for _, name := range c.AgentNames() {
		agent := c.Agents[name]
		if !namePattern.MatchString(name) || name == OwnerName {
			fail("agent %q: a name is lowercase letters, digits, - and _, and not %q", name, OwnerName)
		}
		if !envPattern.MatchString(agent.TokenEnv) {
			fail("agent %q: token_env %q is not an environment variable name", name, agent.TokenEnv)
		} else if other, taken := envs[agent.TokenEnv]; taken {
			fail("agent %q: token_env %s is also %s's", name, agent.TokenEnv, other)
		} else {
			envs[agent.TokenEnv] = "agent " + name
		}
		for _, list := range [][]string{agent.Reads, agent.Posts} {
			for _, source := range list {
				if _, ok := c.Sources[source]; !ok {
					fail("agent %q: %q is not a configured source", name, source)
				}
			}
		}
	}
	return errors.Join(problems...)
}

func (d Distill) problems() []string {
	var out []string
	if d.URL != "" && !httpURL(d.URL) {
		out = append(out, fmt.Sprintf("url %q is not an absolute http or https URL", d.URL))
	}
	if (d.URL == "") != (d.Model == "") {
		out = append(out, "url and model come together")
	}
	if d.APIKeyEnv != "" && !envPattern.MatchString(d.APIKeyEnv) {
		out = append(out, fmt.Sprintf("api_key_env %q is not an environment variable name", d.APIKeyEnv))
	}
	if d.ContextTokens < 1024 {
		out = append(out, "context_tokens must be at least 1024")
	}
	if d.MaxTokens < 64 || d.MaxTokens >= d.ContextTokens {
		out = append(out, "max_tokens must be at least 64 and below context_tokens")
	}
	if d.Attempts < 1 {
		out = append(out, "attempts must be at least 1")
	}
	if d.Poll <= 0 || d.Timeout <= 0 {
		out = append(out, "poll and timeout must be positive")
	}
	if d.MaxDelay < d.Quiet {
		out = append(out, "max_delay must not be shorter than quiet")
	}
	return out
}

func httpURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

// OwnerName is the actor name of the owner.
const OwnerName = "owner"

// SourceNames returns the configured sources, sorted.
func (c Config) SourceNames() []string {
	names := make([]string, 0, len(c.Sources))
	for name := range c.Sources {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// AgentNames returns the configured agents, sorted.
func (c Config) AgentNames() []string {
	names := make([]string, 0, len(c.Agents))
	for name := range c.Agents {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Tokens resolves the owner's and every agent's token from the environment,
// by actor name. A missing, short or shared token is an error: a caller is
// known by its token alone.
func (c Config) Tokens(lookup func(string) (string, bool)) (map[string]string, error) {
	tokens := map[string]string{}
	seen := map[string]string{}
	add := func(name, env string) error {
		value, ok := lookup(env)
		if !ok || len(value) < 16 {
			return fmt.Errorf("%s: %s is unset or shorter than 16 bytes", name, env)
		}
		if other, taken := seen[value]; taken {
			return fmt.Errorf("%s and %s share a token", other, name)
		}
		seen[value] = name
		tokens[name] = value
		return nil
	}
	var problems []error
	problems = append(problems, add(OwnerName, c.Owner.TokenEnv))
	for _, name := range c.AgentNames() {
		problems = append(problems, add(name, c.Agents[name].TokenEnv))
	}
	if err := errors.Join(problems...); err != nil {
		return nil, err
	}
	return tokens, nil
}
