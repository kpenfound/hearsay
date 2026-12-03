package window_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/control"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/window"
)

func TestWindowServiceProcess(t *testing.T) {
	address := os.Getenv("HEARSAY_WINDOW_TEST_URL")
	if address == "" {
		return
	}
	client, err := control.NewClient(address, "01234567890123456789012345678901", control.Identity{Deployment: "test", ConfigDigest: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stats(t.Context()); err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(os.Stdout, "ready")
	calls := 0
	name := os.Getenv("HEARSAY_WINDOW_TEST_PARTICIPANT")
	if err := control.RunParticipant(t.Context(), client, name, []control.Stage{control.Distill, control.Assert, control.Housekeeping},
		func(context.Context, control.Assignment) (control.StageResult, error) {
			calls++
			data, err := json.Marshal(struct{ PID, Calls int }{os.Getpid(), calls})
			return control.StageResult{Complete: true, Evidence: data}, err
		}); err != nil {
		t.Fatal(err)
	}
}

func TestWindowCoordinatesIndependentProcessesAndDuplicateMessages(t *testing.T) {
	host, err := control.OpenHost(t.Context(), inbox.Options{Directory: t.TempDir(), Deployment: "test", ConfigDigest: "test",
		MaxBytes: 1 << 24, MaxPending: 100, MaxPayload: 1 << 20, OutcomeRetention: time.Hour}, "127.0.0.1:0", "01234567890123456789012345678901")
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	stopHost := launch(t, host.Run)
	defer stopHost()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pids := map[string]int{}
	for _, name := range []string{"distiller", "assert-worker"} {
		ctx, cancel := context.WithCancel(t.Context())
		command := exec.CommandContext(ctx, executable, "-test.run=^TestWindowServiceProcess$")
		command.Env = append(os.Environ(), "HEARSAY_WINDOW_TEST_URL=http://"+host.Address().String(), "HEARSAY_WINDOW_TEST_PARTICIPANT="+name)
		stdout, err := command.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		command.Stderr = os.Stderr
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cancel(); _ = command.Wait() })
		pids[name] = command.Process.Pid
		ready := make(chan bool, 1)
		go func() { ready <- bufio.NewScanner(stdout).Scan() }()
		select {
		case ok := <-ready:
			if !ok {
				t.Fatal("worker process did not become ready")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("worker process did not contact private owner")
		}
	}
	stopIngest := launch(t, func(ctx context.Context) error {
		return control.RunParticipant(ctx, host.Store, "ingress", []control.Stage{control.Ingest},
			func(context.Context, control.Assignment) (control.StageResult, error) {
				return control.StageResult{Complete: true}, nil
			})
	})
	defer stopIngest()
	c := newClock()
	stopCoordinator := launch(t, (window.Coordinator{Backend: host.Store, Clock: c}).Run)
	c.set(schedule(t, c))
	first := waitProgress(t, host.Store, func(p window.Progress) bool { return p.State == "complete" })
	stopCoordinator()
	assignment, err := control.Read[control.Assignment](t.Context(), host.Store, control.Assignments, "distiller")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Put(t.Context(), host.Store, control.Assignments, "distiller", assignment.Version, assignment.Value.Fence, assignment.Value); err != nil {
		t.Fatal(err)
	}
	stopCoordinator = launch(t, (window.Coordinator{Backend: host.Store, Clock: c}).Run)
	c.set(first.NextAt)
	finished := waitProgress(t, host.Store, func(p window.Progress) bool { return p.State == "complete" && p.Generation == 2 })
	for name, pid := range pids {
		current, err := control.Read[control.Assignment](t.Context(), host.Store, control.Assignments, name)
		if err != nil {
			t.Fatal(err)
		}
		completion, err := control.Read[control.Completion](t.Context(), host.Store, control.Completions, current.Value.ID)
		if err != nil {
			t.Fatal(err)
		}
		var evidence struct{ PID, Calls int }
		if err := json.Unmarshal(completion.Value.Evidence, &evidence); err != nil {
			t.Fatal(err)
		}
		if evidence.PID != pid || evidence.Calls != 4 || current.Value.Fence != finished.Window.Fence {
			t.Fatalf("process %s (%s) evidence = %+v, assignment=%+v", name, strconv.Itoa(pid), evidence, current.Value)
		}
	}
	if finished.Window.Fence <= first.Window.Fence {
		t.Fatal("restarted coordinator reused ownership fence")
	}
	stopCoordinator()
}
