// Package inbox provides the single-writer durable acceptance and local state boundary.
package inbox

import (
	"context"
	"errors"
	"time"
)

// Errors describe refusals without exposing record contents.
var (
	ErrCapacity = errors.New("inbox capacity exhausted")
	ErrNotFound = errors.New("receipt or state not found")
	ErrExpired  = errors.New("acceptance identity expired")
	ErrConflict = errors.New("identity or state version conflict")
	ErrFenced   = errors.New("ownership fence rejected")
	ErrInvalid  = errors.New("invalid inbox request")
	ErrRecovery = errors.New("ownership handoff requires commit recovery")
	ErrStorage  = errors.New("inbox storage unavailable")
)

// AssignmentNamespace identifies versioned stage admissions protected by commit handoff.
const AssignmentNamespace = "stage_assignments"

// Status is a durable replay outcome.
type Status string

// Replay statuses distinguish resolved records from retryable work.
const (
	Pending   Status = "pending"
	Retryable Status = "retryable"
	Committed Status = "committed"
	Terminal  Status = "terminal"
)

// Outcome contains only a safe machine code and committed identifiers, never source text.
type Outcome struct {
	Status    Status `json:"status"`
	Code      string `json:"code,omitempty"`
	Reference string `json:"reference,omitempty"`
}

// Resolved reports whether replay has positively resolved a record.
func (o Outcome) Resolved() bool { return o.Status == Committed || o.Status == Terminal }

// AppendRequest identifies one logical acceptance within an authenticated owner and kind.
type AppendRequest struct {
	Kind     string `json:"kind"`
	Identity string `json:"identity"`
	Owner    string `json:"owner"`
	Payload  []byte `json:"payload"`
}

// Receipt identifies a durable acceptance and its global sequence.
type Receipt struct {
	ID       string `json:"id"`
	Sequence uint64 `json:"sequence"`
}

// Record is an acceptance and its latest durable replay result.
type Record struct {
	Receipt Receipt `json:"receipt"`
	AppendRequest
	AcceptedAt time.Time `json:"accepted_at"`
	UpdatedAt  time.Time `json:"updated_at"`
	Redacted   bool      `json:"redacted,omitempty"`
	Outcome    Outcome   `json:"outcome"`
}

// State is a versioned local checkpoint or coordination value.
type State struct {
	Version uint64 `json:"version"`
	Data    []byte `json:"data"`
}

// Change compares the current version (zero means absent) before an optional replacement.
type Change struct {
	// CheckOnly compares the version without modifying the value or advancing its version.
	CheckOnly bool   `json:"check_only,omitempty"`
	Namespace string `json:"namespace"`
	Key       string `json:"key"`
	Expected  uint64 `json:"expected"`
	Data      []byte `json:"data"`
}

// Batch commits accepted work and its checkpoints together. A nonzero Fence must be current.
type Batch struct {
	Appends []AppendRequest `json:"appends,omitempty"`
	Changes []Change        `json:"changes,omitempty"`
	Fence   uint64          `json:"fence,omitempty"`
}

// BatchResult is returned only after the entire batch commits.
type BatchResult struct {
	Receipts []Receipt `json:"receipts"`
	Versions []uint64  `json:"versions"`
}

// OutcomeRequest records a confirmed replay result, optionally fenced.
type OutcomeRequest struct {
	Receipt string  `json:"receipt"`
	Outcome Outcome `json:"outcome"`
	Fence   uint64  `json:"fence,omitempty"`
}

// Stats exposes backlog and bounded logical storage usage without payloads.
type Stats struct {
	Handoff      bool      `json:"handoff"`
	Reservations int       `json:"reservations"`
	Sequence     uint64    `json:"sequence"`
	Pending      int       `json:"pending"`
	Retryable    int       `json:"retryable"`
	Oldest       time.Time `json:"oldest,omitempty"`
	Bytes        int64     `json:"bytes"`
	Fence        uint64    `json:"fence"`
}

// Backend is shared by the owner and authenticated separate-process clients.
type Backend interface {
	Append(context.Context, AppendRequest) (Receipt, error)
	Accept(context.Context, Batch) (BatchResult, error)
	CaptureCutoff(context.Context, string) (uint64, error)
	PendingThrough(context.Context, uint64, uint64, int) ([]Record, error)
	RecordOutcome(context.Context, OutcomeRequest) error
	LookupReceipt(context.Context, string, string) (Record, error)
	LoadState(context.Context, string, string) (State, error)
	WaitState(context.Context, string, string, uint64) (State, error)
	ReserveCommit(context.Context, CommitRequest) (CommitPermit, error)
	ValidateCommit(context.Context, CommitPermit) error
	ReleaseCommit(context.Context, CommitPermit) error
	AcquireFence(context.Context, string) (uint64, error)
	Prune(context.Context, time.Time) (int, error)
	Compact(context.Context, Batch, uint64) (int, error)
	Stats(context.Context) (Stats, error)
}

// CommitRequest identifies one outer transaction under a live assignment.
type CommitRequest struct {
	ID                string `json:"id"`
	Fence             uint64 `json:"fence"`
	Participant       string `json:"participant"`
	AssignmentID      string `json:"assignment_id"`
	AssignmentVersion uint64 `json:"assignment_version"`
}

// CommitPermit binds a durable reservation to a deployment and handoff epoch.
type CommitPermit struct {
	CommitRequest
	Deployment string `json:"deployment"`
	Epoch      uint64 `json:"epoch"`
}

// CommitBarrier holds authoritative commit exclusion while transition persists ownership.
type CommitBarrier func(ctx context.Context, deployment string, transition func() error) error
