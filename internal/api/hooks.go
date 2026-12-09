package api

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

func (s *Server) serveHook(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	source := r.PathValue("source")
	attrs := map[string]string{"hearsay.source": source}
	result, status, refusal := s.post(r, source, attrs)
	if refusal != nil {
		status = refusal.Status
		attrs["hearsay.outcome"], attrs["hearsay.code"] = "refused", refusal.Code
	}
	attrs["hearsay.status"] = telemetry.Int(status)
	s.emit(r, "hearsay.post", started, attrs)
	switch {
	case refusal != nil:
		writeJSON(w, status, refusal)
	case status == http.StatusNoContent:
		w.WriteHeader(status)
	default:
		writeJSON(w, status, result)
	}
}

func (s *Server) post(r *http.Request, source string, attrs map[string]string) (client.PostResult, int, *client.Error) {
	actor, as, refusal := s.authenticate(r)
	if refusal != nil {
		return client.PostResult{}, 0, refusal
	}
	attrs["hearsay.actor"] = actor.Name
	if as != "" {
		return client.PostResult{}, 0, refuse(http.StatusBadRequest, client.CodeInvalid, "a record is posted as yourself")
	}
	if _, ok := s.cfg.Sources[source]; !ok || !slices.Contains(actor.Posts, source) {
		return client.PostResult{}, 0, refuse(http.StatusForbidden, client.CodeForbidden, "you may not post to that source")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, client.MaxRecordBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return client.PostResult{}, 0, refuse(http.StatusRequestEntityTooLarge, client.CodeTooLarge, "a record is at most 4 MiB")
		}
		return client.PostResult{}, 0, refuse(http.StatusBadRequest, client.CodeInvalid, "the body could not be read")
	}
	rec, err := client.ParseRecord(raw)
	if err != nil {
		return client.PostResult{}, 0, refuse(http.StatusBadRequest, client.CodeInvalid, "%s", err.Error())
	}
	attrs["hearsay.kind"] = rec.Kind
	if rec.Deleted {
		attrs["hearsay.deletion"] = "true"
	}
	result, err := s.store.Post(r.Context(), source, actor.Name, rec, store.Pace{Quiet: s.cfg.Distill.Quiet.D(), MaxDelay: s.cfg.Distill.MaxDelay.D()})
	switch {
	case errors.Is(err, store.ErrConflict):
		return client.PostResult{}, 0, refuse(http.StatusConflict, client.CodeConflict, "%s", err.Error())
	case err != nil:
		telemetry.Logger(r.Context()).ErrorContext(r.Context(), "a record could not be stored", "source", source, "kind", rec.Kind, "error", err.Error())
		return client.PostResult{}, 0, errInternal
	case !result.Stored:
		attrs["hearsay.outcome"] = "unchanged"
		return result, http.StatusNoContent, nil
	}
	attrs["hearsay.outcome"] = "stored"
	return result, http.StatusAccepted, nil
}
