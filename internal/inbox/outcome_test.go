package inbox_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/kpenfound/hearsay/internal/inbox"
)

func TestOutcomeReferencesFitTheReservedStorage(t *testing.T) {
	for _, tt := range []struct {
		name      string
		reference string
		want      error
	}{
		{"encoded event identity", strings.Repeat("%C3%BC", 256), nil},
		{"escaped outcome exceeds reserve", strings.Repeat("<", 2048), inbox.ErrInvalid},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, err := inbox.Open(t.Context(), options(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			receipt, err := store.Append(t.Context(), request("one"))
			if err != nil {
				t.Fatal(err)
			}
			err = store.RecordOutcome(t.Context(), inbox.OutcomeRequest{Receipt: receipt.ID, Outcome: inbox.Outcome{Status: inbox.Committed, Reference: tt.reference}})
			if !errors.Is(err, tt.want) {
				t.Fatalf("RecordOutcome() = %v; want %v", err, tt.want)
			}
			record, err := store.LookupReceipt(t.Context(), "caller", receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want != nil {
				if record.Outcome.Status != inbox.Pending {
					t.Fatalf("refused outcome = %+v; want pending", record.Outcome)
				}
			} else if record.Outcome.Status != inbox.Committed || record.Outcome.Reference != tt.reference {
				t.Fatalf("committed outcome = %+v; want full reference", record.Outcome)
			}
		})
	}
}
