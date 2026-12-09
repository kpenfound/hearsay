// Package store is Hearsay's Postgres storage: the records agents post (L0),
// the documents built from them (L1), the entities and decisions they
// declare (L2), and the queue of documents waiting for a model.
package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kpenfound/hearsay/client"
)

// Errors a caller distinguishes.
var (
	// ErrNotFound is returned for an id nothing is held under.
	ErrNotFound = errors.New("not found")
	// ErrConflict is returned for a record that contradicts what is held.
	ErrConflict = errors.New("conflict")
)

// Store reads and writes every layer.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a store on pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Scope narrows a read to a source, and within it to a project or one of
// its workstreams.
type Scope struct {
	Source     string
	Project    string
	Workstream string
}

// Entity is the id of the scope's project or workstream, or "" for a whole
// source.
func (s Scope) Entity() string {
	if s.Project == "" {
		return ""
	}
	return client.EntityID(s.Source, s.Project, s.Workstream)
}

// ParseEntity reads an entity id back into a scope.
func ParseEntity(id string) (Scope, bool) {
	parts := strings.SplitN(id, ":", 3)
	if len(parts) != 3 || parts[0] != "work" || parts[1] == "" {
		return Scope{}, false
	}
	project, workstream, _ := strings.Cut(parts[2], "#")
	if !client.ValidID(project) || (workstream != "" && !client.ValidID(workstream)) || strings.HasSuffix(parts[2], "#") {
		return Scope{}, false
	}
	return Scope{Source: parts[1], Project: project, Workstream: workstream}, true
}

// DocumentID is the id of the document built from an artifact.
func DocumentID(source, artifact string) string { return "l1:" + source + ":" + artifact }

// ParseDocumentID reads a document id back into its source and artifact.
func ParseDocumentID(id string) (source, artifact string, ok bool) {
	parts := strings.SplitN(id, ":", 3)
	if len(parts) != 3 || parts[0] != "l1" || parts[1] == "" || parts[2] == "" {
		return "", "", false
	}
	return parts[1], parts[2], true
}

// RecordID is the public id of an L0 record.
func RecordID(n int64) string { return "l0:" + strconv.FormatInt(n, 10) }

// ParseRecordID reads a record id back into its number.
func ParseRecordID(id string) (int64, bool) {
	rest, ok := strings.CutPrefix(id, "l0:")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(rest, 10, 64)
	return n, err == nil && n > 0
}

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning a transaction: %w", err)
	}
	if err := fn(tx); err != nil {
		return errors.Join(err, rollback(ctx, tx))
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing: %w", err)
	}
	return nil
}

func rollback(ctx context.Context, tx pgx.Tx) error {
	if err := tx.Rollback(context.WithoutCancel(ctx)); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return fmt.Errorf("rolling back: %w", err)
	}
	return nil
}

type where struct {
	clauses []string
	args    []any
}

func (w *where) add(clause string, args ...any) {
	for _, arg := range args {
		w.args = append(w.args, arg)
		clause = strings.Replace(clause, "?", "$"+strconv.Itoa(len(w.args)), 1)
	}
	w.clauses = append(w.clauses, clause)
}

func (w *where) arg(v any) string {
	w.args = append(w.args, v)
	return "$" + strconv.Itoa(len(w.args))
}

func (w *where) sql() string {
	if len(w.clauses) == 0 {
		return "TRUE"
	}
	return strings.Join(w.clauses, " AND ")
}

func (w *where) scope(column string, scope Scope) {
	entity := scope.Entity()
	switch {
	case entity == "":
	case scope.Workstream != "":
		w.add(column+" = ?", entity)
	default:
		w.add("("+column+" = ? OR starts_with("+column+", ?))", entity, entity+"#")
	}
}
