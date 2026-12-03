package inbox_test

import (
	"errors"
	"os"
	"os/exec"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestWriteFailureProcess(t *testing.T) {
	dir := os.Getenv("HEARSAY_TEST_WRITE_FAILURE_DIR")
	if dir == "" {
		return
	}
	s, err := inbox.Open(t.Context(), options(dir))
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Append(t.Context(), request("acknowledged"))
	if err != nil {
		t.Fatal(err)
	}
	var limit unix.Rlimit
	if err = unix.Getrlimit(unix.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	limit.Cur = 1
	if err = unix.Setrlimit(unix.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	refused, err := s.Append(t.Context(), request("write-fails"))
	if !errors.Is(err, inbox.ErrStorage) || refused.ID != "" {
		t.Fatalf("write failure acknowledged: %+v, %v", refused, err)
	}
	if first.Sequence != 1 {
		t.Fatal("unexpected acknowledged sequence")
	}
	os.Exit(0)
}

func TestFailedWritePreservesAcknowledgedWork(t *testing.T) {
	t.Run("filesystem refuses commit writes", func(t *testing.T) {
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWriteFailureProcess$")
		cmd.Env = append(os.Environ(), "HEARSAY_TEST_WRITE_FAILURE_DIR="+dir)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("write failure process: %v\n%s", err, output)
		}
		s, err := inbox.Open(t.Context(), options(dir))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		receipt, err := s.Append(t.Context(), request("acknowledged"))
		if err != nil || receipt.Sequence != 1 {
			t.Fatalf("acknowledged work lost after failed commit: %+v, %v", receipt, err)
		}
		record, err := s.LookupReceipt(t.Context(), "caller", receipt.ID)
		if err != nil || record.Identity != "acknowledged" || record.Outcome.Status != inbox.Pending {
			t.Fatalf("recovered acknowledgment = %+v, %v", record, err)
		}
	})
}
