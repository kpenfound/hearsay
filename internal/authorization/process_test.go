package authorization_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/authorization"
	"github.com/kpenfound/hearsay/internal/control"
)

// TestAuthorizationOwnerProcess hosts the real private boundary in a child process.
func TestAuthorizationOwnerProcess(t *testing.T) {
	dir := os.Getenv("HEARSAY_AUTHORITY_PROCESS_DIRECTORY")
	if dir == "" {
		return
	}
	host, err := control.OpenHost(t.Context(), options(dir), "127.0.0.1:0", token)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	fmt.Fprintln(os.Stdout, "http://"+host.Address().String())
	if err := host.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func ownerProcess(t *testing.T, dir string) (authorization.Authority, func()) {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAuthorizationOwnerProcess$")
	command.Env = append(os.Environ(), "HEARSAY_AUTHORITY_PROCESS_DIRECTORY="+dir)
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		_ = command.Process.Kill()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Error("private owner failed to stop")
		}
	}
	t.Cleanup(stop)
	lines := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(output)
		if scanner.Scan() {
			lines <- scanner.Text()
		} else {
			lines <- ""
		}
	}()
	var address string
	select {
	case address = <-lines:
	case <-time.After(5 * time.Second):
		t.Fatal("private owner failed to bind")
	}
	client, err := control.NewClient(address, token, control.Identity{Deployment: "test", ConfigDigest: "digest"})
	if err != nil {
		stop()
		t.Fatalf("private owner startup: %v; %s", err, stderr.String())
	}
	return authorization.Authority{Backend: client, Digest: "digest"}, stop
}

func TestSeparateProcessReconnectPreservesSecurityExclusion(t *testing.T) {
	for _, name := range []string{"pending source invalidation", "lost response participant"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			a, stop := ownerProcess(t, dir)
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			stamp, err := a.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if name == "lost response participant" {
				if _, err := a.Publish(t.Context(), stamp); err != nil {
					t.Fatal(err)
				}
			} else if _, err := a.Begin(t.Context(), "private", "container", authorization.Resync); err != nil {
				t.Fatal(err)
			}
			stop()
			a, stop = ownerProcess(t, dir)
			defer stop()
			if err := a.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			if name == "lost response participant" {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if _, err := a.Begin(ctx, "delete", "container", authorization.Deletion); err == nil {
					t.Fatal("restart expired an outstanding transmission")
				}
			}
			if _, err := a.Snapshot(t.Context()); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("reconnect granted unsafe fallback: %v", err)
			}
			if _, err := a.Publish(t.Context(), stamp); !errors.Is(err, authorization.ErrUnsafe) {
				t.Fatalf("reconnect accepted superseded response: %v", err)
			}
		})
	}
}
