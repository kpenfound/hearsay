package journey

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/cli"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

func TestTheTwoCommandsServeFromOneConfigurationFile(t *testing.T) {
	t.Parallel()
	databaseURL := os.Getenv("HEARSAY_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("HEARSAY_DATABASE_URL is not set")
	}
	m := &model{}
	m.on(func(modelCall) reply { return answer("Distilled by the distiller command.", "") })
	modelServer := httptest.NewServer(m)
	t.Cleanup(modelServer.Close)

	probe, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()
	source := "cmd-" + telemetry.NewID(4)
	path := filepath.Join(t.TempDir(), "config.toml")
	config := fmt.Sprintf(`[listen]
api = %q

[database]
url_env = "JOURNEY_DATABASE_URL"

[distill]
url = %q
model = "stand-in-model"
quiet = "0s"
max_delay = "0s"
poll = "10ms"

[owner]
token_env = "JOURNEY_OWNER_TOKEN"

[sources.%s]
kind = "work"

[agents.osmia]
token_env = "JOURNEY_OSMIA_TOKEN"
reads = [%q]
posts = [%q]
`, address, modelServer.URL+"/v1", source, source, source)
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	env := func(key string) (string, bool) {
		v, ok := map[string]string{"JOURNEY_DATABASE_URL": databaseURL, "JOURNEY_OWNER_TOKEN": ownerToken, "JOURNEY_OSMIA_TOKEN": osmiaToken,
			"HEARSAY_LOG_LEVEL": "warn"}[key]
		return v, ok
	}

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	var logs [2]bytes.Buffer
	for i, command := range []string{"api", "distiller"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := cli.Run(ctx, cli.Invocation{Args: []string{command, "--config", path}, Stdout: &logs[i], Stderr: &logs[i], Getenv: env})
			if err != nil && ctx.Err() == nil {
				t.Errorf("hearsay %s stopped: %v\n%s", command, err, logs[i].String())
			}
		}()
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	w := &world{t: t, url: "http://" + address}
	w.eventually("the api command to be ready", func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, w.url+"/readyz", nil)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	w.owner = &client.Client{URL: w.url, Token: ownerToken}
	posted, err := (&client.Client{URL: w.url, Token: osmiaToken}).Post(t.Context(), source,
		client.Record{Kind: client.KindUpdate, Project: "p1", Update: "u1", Text: "Posted to the api command.", CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if doc := w.distilled(posted.Document); doc.Summary != "Distilled by the distiller command." {
		t.Errorf("the document holds %q, want the distiller command's summary", doc.Summary)
	}

	var out, errOut bytes.Buffer
	if err := cli.Run(t.Context(), cli.Invocation{Args: []string{"config", "validate", path}, Stdout: &out, Stderr: &errOut,
		Getenv: func(string) (string, bool) { return "", false }}); err != nil || out.String() != path+" is valid: 1 sources, 1 agents\n" {
		t.Errorf("config validate printed %q, %v", out.String(), err)
	}
}
