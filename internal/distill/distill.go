// Package distill is the distiller: it takes documents off the queue, asks
// the model for a summary of each, and stores the answer with a record of
// what produced it.
package distill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kpenfound/hearsay/client"
	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/llm"
	"github.com/kpenfound/hearsay/internal/store"
	"github.com/kpenfound/hearsay/internal/telemetry"
)

// Model answers one completion request.
type Model interface {
	Complete(ctx context.Context, req llm.Request) (llm.Response, error)
}

// Deps is what the distiller runs on.
type Deps struct {
	Store *store.Store
	Model Model
	// Endpoint is the host of the completions endpoint, recorded with every
	// distillation.
	Endpoint string
	Spans    telemetry.Sink
}

const maxRetryDelay = 5 * time.Minute

// Run distills the documents of the configured sources as they come due,
// one at a time, until ctx is done.
func Run(ctx context.Context, cfg config.Config, deps Deps) error {
	if cfg.Distill.URL == "" {
		return errors.New("the distiller needs [distill] url and model")
	}
	if deps.Spans == nil {
		deps.Spans = telemetry.Discard
	}
	d := &distiller{cfg: cfg.Distill, sources: cfg.SourceNames(), deps: deps}
	log := telemetry.Logger(ctx)
	log.InfoContext(ctx, "distiller started", "model", d.cfg.Model, "endpoint", deps.Endpoint, "context_tokens", d.cfg.ContextTokens,
		"prompt_version", PromptVersion, "sources", len(d.sources))
	wait := time.NewTimer(0)
	defer wait.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-wait.C:
		}
		job, err := deps.Store.Claim(ctx, d.sources, d.cfg.Timeout.D()+30*time.Second)
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil:
			log.ErrorContext(ctx, "the queue could not be read", "error", err.Error())
			wait.Reset(d.cfg.Poll.D())
		case job == nil:
			wait.Reset(d.cfg.Poll.D())
		default:
			if err := d.distill(ctx, job); err != nil && ctx.Err() == nil {
				log.ErrorContext(ctx, "a distillation could not be recorded", "document", job.DocumentID, "error", err.Error())
			}
			wait.Reset(0)
		}
	}
}

type distiller struct {
	cfg     config.Distill
	sources []string
	deps    Deps
}

func (d *distiller) distill(ctx context.Context, job *store.Job) error {
	log := telemetry.Logger(ctx)
	started := time.Now()
	span := telemetry.Span{Name: "hearsay.distill", Trace: telemetry.Trace{ID: telemetry.NewID(16)}, ID: telemetry.NewID(8), Start: started,
		Attributes: map[string]string{
			"hearsay.source": job.Source, "hearsay.document": job.DocumentID, "hearsay.document_kind": job.Kind,
			"hearsay.attempt": telemetry.Int(job.Attempt), "hearsay.queue_wait_ms": telemetry.Int(started.Sub(job.EnqueuedAt).Milliseconds()),
		}}
	finish := func(outcome, reason string) {
		span.End = time.Now()
		span.Attributes["hearsay.outcome"] = outcome
		if reason != "" {
			span.Attributes["hearsay.reason"] = reason
		}
		d.deps.Spans.Emit(span)
	}

	message, truncated := Input(job.Kind, job.Title, job.Text, Budget(d.cfg.ContextTokens, d.cfg.MaxTokens))
	callCtx, cancel := context.WithTimeout(ctx, d.cfg.Timeout.D())
	resp, callErr := d.deps.Model.Complete(callCtx, llm.Request{System: system, User: message, SchemaName: schemaName,
		Schema: json.RawMessage(schema), MaxTokens: d.cfg.MaxTokens})
	cancel()
	ended := time.Now()

	var answer Answer
	reason := ""
	if callErr != nil {
		reason = llm.ReasonUnreachable
		var modelErr *llm.Error
		if errors.As(callErr, &modelErr) {
			reason = modelErr.Reason
		}
	} else if parsed, err := Parse(resp.Content, resp.FinishReason, len(job.Text)); err != nil {
		refusal, _ := AsRefusal(err)
		reason = refusal.Reason
	} else {
		answer = parsed
	}
	model := resp.Model
	if model == "" {
		model = d.cfg.Model
	}
	d.completionSpan(span, job, started, ended, resp, model, len(job.Text), truncated, reason)

	if reason != "" {
		if ctx.Err() != nil {
			return nil
		}
		retryIn := min(d.cfg.Poll.D()*time.Duration(job.Attempt), maxRetryDelay)
		gaveUp, err := d.deps.Store.Fail(ctx, job, reason, d.cfg.Attempts, retryIn)
		if err != nil {
			finish("error", reason)
			return err
		}
		outcome := "retry"
		if gaveUp {
			outcome = "failed"
		}
		log.WarnContext(ctx, "a distillation attempt failed", "document", job.DocumentID, "attempt", job.Attempt, "reason", reason, "gave_up", gaveUp)
		finish(outcome, reason)
		return nil
	}
	err := d.deps.Store.Complete(ctx, job, store.Distilled{
		Summary: answer.Summary, Outcome: answer.Outcome, OpenQuestions: answer.OpenQuestions,
		By: client.Distillation{
			Model: model, Endpoint: d.deps.Endpoint, PromptVersion: PromptVersion, ContextTokens: d.cfg.ContextTokens,
			InputChars: len(job.Text), TruncatedChars: truncated, Attempts: job.Attempt, PromptTokens: resp.PromptTokens,
			CompletionTokens: resp.CompletionTokens, DurationMS: ended.Sub(started).Milliseconds(),
		},
	})
	if err != nil {
		finish("error", "")
		return fmt.Errorf("storing the distillation: %w", err)
	}
	log.InfoContext(ctx, "document distilled", "document", job.DocumentID, "model", model, "attempt", job.Attempt,
		"duration_ms", ended.Sub(started).Milliseconds(), "truncated_chars", truncated)
	finish("distilled", "")
	return nil
}

func (d *distiller) completionSpan(parent telemetry.Span, job *store.Job, started, ended time.Time, resp llm.Response, model string, inputChars, truncated int, reason string) {
	outcome := "ok"
	if reason != "" {
		outcome = reason
	}
	attrs := map[string]string{
		"hearsay.task": "distill", "hearsay.model": model, "hearsay.endpoint": d.deps.Endpoint, "hearsay.prompt_version": PromptVersion,
		"hearsay.source": job.Source, "hearsay.document_kind": job.Kind, "hearsay.attempt": telemetry.Int(job.Attempt),
		"hearsay.input_chars": telemetry.Int(inputChars), "hearsay.truncated_chars": telemetry.Int(truncated),
		"hearsay.context_tokens": telemetry.Int(d.cfg.ContextTokens), "hearsay.max_tokens": telemetry.Int(d.cfg.MaxTokens),
		"hearsay.prompt_tokens": telemetry.Int(resp.PromptTokens), "hearsay.completion_tokens": telemetry.Int(resp.CompletionTokens),
		"hearsay.context_share_pct": telemetry.Int((resp.PromptTokens + d.cfg.MaxTokens) * 100 / d.cfg.ContextTokens),
		"hearsay.finish_reason":     resp.FinishReason, "hearsay.outcome": outcome,
	}
	d.deps.Spans.Emit(telemetry.Span{Name: "hearsay.completion", Trace: parent.Under(), ID: telemetry.NewID(8), Start: started, End: ended, Attributes: attrs})
}
