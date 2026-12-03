package push

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/inbox"
)

// Lookup serves safe, source/caller-scoped receipt metadata.
func Lookup(w http.ResponseWriter, r *http.Request, queue connector.Acceptance, caller, id string) {
	record, err := queue.Lookup(r.Context(), caller, id)
	switch {
	case errors.Is(err, inbox.ErrNotFound):
		http.Error(w, "receipt not found", http.StatusNotFound)
	case err != nil:
		http.Error(w, "receipt lookup unavailable", http.StatusServiceUnavailable)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ReceiptStatus{Receipt: record.Receipt, Outcome: record.Outcome})
	}
}

// Enqueue acknowledges only committed local acceptance.
func Enqueue(w http.ResponseWriter, r *http.Request, queue connector.Acceptance, source, caller, identity string, raw []byte) bool {
	receipt, err := queue.Accept(r.Context(), caller, identity, raw)
	if err != nil {
		status := Status(err)
		switch {
		case errors.Is(err, inbox.ErrConflict):
			status = http.StatusConflict
		case errors.Is(err, inbox.ErrExpired):
			status = http.StatusGone
		case status == http.StatusInternalServerError:
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "request could not be queued", status)
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Location", connector.HookPath(source)+"/receipts/"+receipt.ID)
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(Queued{Status: "queued", Receipt: receipt})
	return true
}
