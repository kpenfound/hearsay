// Package control defines the authenticated private protocol for the durable owner and service clients.
package control

import (
	"time"
)

// ProtocolVersion identifies the wire contract; incompatible peers fail before dispatch.
const ProtocolVersion = "3"

// Identity binds messages to one deployment and loaded configuration.
type Identity struct {
	Deployment   string
	ConfigDigest string
}

// Stage identifies a bounded business stage; the coordinator owns its ordering.
type Stage string

// Shared stage names are transport contracts, not scheduling logic.
const (
	Ingest                 Stage = "ingest"
	Sources                Stage = "sources"
	CaptureAuthorization   Stage = "capture_authorization"
	ReconcileAuthorization Stage = "reconcile_authorization"
	Distill                Stage = "distill"
	Assert                 Stage = "assert"
	Housekeeping           Stage = "housekeeping"
	Projection             Stage = "projection"
)

// Window is durable coordinator progress under one ownership fence.
type Window struct {
	ID        string    `json:"id"`
	Cutoff    uint64    `json:"cutoff"`
	Stage     Stage     `json:"stage"`
	Fence     uint64    `json:"fence"`
	StartedAt time.Time `json:"started_at"`
}

// Assignment admits bounded work to a named participant.
type Assignment struct {
	Generation          uint64    `json:"generation"`
	ExpiresAt           time.Time `json:"expires_at"`
	ID                  string    `json:"id"`
	WindowID            string    `json:"window_id"`
	Cutoff              uint64    `json:"cutoff"`
	Stage               Stage     `json:"stage"`
	Participant         string    `json:"participant"`
	Fence               uint64    `json:"fence"`
	InvalidationVersion uint64    `json:"invalidation_version"`
}

// Completion reports either confirmed completion or blocked work, with safe evidence.
type Completion struct {
	RetryAt      time.Time `json:"retry_at,omitempty"`
	AssignmentID string    `json:"assignment_id"`
	WindowID     string    `json:"window_id"`
	Participant  string    `json:"participant"`
	Fence        uint64    `json:"fence"`
	Complete     bool      `json:"complete"`
	Code         string    `json:"code,omitempty"`
	Evidence     []byte    `json:"evidence,omitempty"`
}

// Invalidation carries a monotonic trusted authorization or deletion version.
type Invalidation struct {
	ID      string `json:"id"`
	Scope   string `json:"scope"`
	Version uint64 `json:"version"`
	Fence   uint64 `json:"fence"`
}

// InvalidationAck confirms that a participant has applied a specific version.
type InvalidationAck struct {
	ID          string `json:"id"`
	Participant string `json:"participant"`
	Version     uint64 `json:"version"`
}

// PrepareGeneration requests bounded projection preparation for a fixed window.
type PrepareGeneration struct {
	WindowID            string   `json:"window_id"`
	Generation          uint64   `json:"generation"`
	Fence               uint64   `json:"fence"`
	InvalidationVersion uint64   `json:"invalidation_version"`
	Participants        []string `json:"participants"`
}

// PreparedGeneration reports a participant's committed preparation.
type PreparedGeneration struct {
	Generation          uint64 `json:"generation"`
	Participant         string `json:"participant"`
	Fence               uint64 `json:"fence"`
	InvalidationVersion uint64 `json:"invalidation_version"`
	Complete            bool   `json:"complete"`
	Code                string `json:"code,omitempty"`
}

// PublishGeneration identifies a completely prepared generation for publication.
type PublishGeneration struct {
	WindowID            string    `json:"window_id"`
	Generation          uint64    `json:"generation"`
	Fence               uint64    `json:"fence"`
	InvalidationVersion uint64    `json:"invalidation_version"`
	CompletedAt         time.Time `json:"completed_at"`
}
