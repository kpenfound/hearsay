// Package cli is the hearsay command: the two services, the schema and
// configuration commands, and the owner's commands for exploring what
// Hearsay holds through its API.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
)

// Invocation is one run of the command: its arguments, where it writes, and
// how it reads the environment.
type Invocation struct {
	Args   []string
	Stdout io.Writer
	Stderr io.Writer
	Getenv func(string) (string, bool)
}

func (in Invocation) env(key, fallback string) string {
	if v, ok := in.Getenv(key); ok && v != "" {
		return v
	}
	return fallback
}

type command struct {
	name    string
	args    string
	summary string
	run     func(ctx context.Context, in Invocation, args []string) error
}

func commands() []command {
	return []command{
		{"api", "[--config path]", "Serve the hooks agents post to and the calls they read with.", runAPI},
		{"distiller", "[--config path]", "Distill queued documents with the configured model.", runDistiller},
		{"migrate", "up|status [--config path]", "Apply the schema migrations, or list them.", runMigrate},
		{"config", "validate [path]", "Check a configuration file and say what is wrong with it.", runConfig},
		{"status", "", "The service, its sources and the distillation queue.", runStatus},
		{"sources", "", "Each source and what it holds.", runSources},
		{"entities", "[scope]", "The projects and workstreams within a scope.", runEntities},
		{"docs", "[--scope s] [--kind k] [--model m] [--limit n]", "Documents, most recently active first.", runDocs},
		{"doc", "<id>", "One document: its distillation, its text and the records behind it.", runDoc},
		{"record", "<id>", "One record as it was posted.", runRecord},
		{"decisions", "[--scope s] [--limit n]", "Recorded decisions, newest first.", runDecisions},
		{"history", "<decision document id>", "The chain of decisions one decision belongs to.", runHistory},
		{"search", "<query> [--scope s] [--limit n] [--since t] [--until t]", "Full-text search over documents.", runSearch},
		{"bundle", "<scope>", "The context bundle an agent receives for a scope.", runBundle},
		{"delete", "<id> --yes", "Remove one artifact and everything derived from it.", runDelete},
		{"redistill", "[--model m] [--prompt-version v]", "Queue documents to be distilled again.", runRedistill},
		{"version", "", "Print version, commit and build date.", runVersion},
	}
}

// Run executes one invocation.
func Run(ctx context.Context, in Invocation) error {
	if len(in.Args) == 0 || in.Args[0] == "help" || in.Args[0] == "-h" || in.Args[0] == "--help" {
		usage(in.Stdout)
		if len(in.Args) == 0 {
			return errors.New("no command given")
		}
		return nil
	}
	name := in.Args[0]
	if name == "--version" {
		name = "version"
	}
	for _, cmd := range commands() {
		if cmd.name != name {
			continue
		}
		err := cmd.run(ctx, in, in.Args[1:])
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return fmt.Errorf("unknown command %q; run `hearsay help`", in.Args[0])
}

func usage(w io.Writer) {
	fmt.Fprint(w, "hearsay holds what your agents record about their work and serves it back as context.\n\nUsage:\n\n  hearsay <command> [flags]\n\nCommands:\n\n")
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, cmd := range commands() {
		fmt.Fprintf(tw, "  %s\t%s\n", strings.TrimSpace(cmd.name+" "+cmd.args), cmd.summary)
	}
	_ = tw.Flush()
	fmt.Fprint(w, "\nThe exploring commands call the API at HEARSAY_URL with the token in HEARSAY_OWNER_TOKEN,\nand take --json for the API's own answer and --as <agent> to read as that agent would.\n")
}

func newFlags(in Invocation, name string) *flag.FlagSet {
	fs := flag.NewFlagSet("hearsay "+name, flag.ContinueOnError)
	fs.SetOutput(in.Stderr)
	return fs
}

// parse parses flags wherever they stand among the arguments and returns
// the positional arguments in order.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			return positional, nil
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

func exactly(positional []string, n int, what string) error {
	if len(positional) != n {
		return fmt.Errorf("expected %s", what)
	}
	return nil
}
