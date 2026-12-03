//go:build integration

package l1_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/db/dbtest"
	"github.com/kpenfound/hearsay/internal/l0"
	"github.com/kpenfound/hearsay/internal/l1"
)

func TestDerivedACLVerificationRequiresEveryCurrentAndRetainedGrant(t *testing.T) {
	for _, name := range []string{"unchanged", "stale public", "repaired subset", "widened current", "missing provenance", "retracted", "cross source", "later page"} {
		t.Run(name, func(t *testing.T) {
			pool := dbtest.Pool(t)
			source := dbtest.UniqueID()
			fake := connector.NewFake(connector.SourceConfig{ID: source})
			root := fake.NewEvent(connector.KindIssue, "issue", "Source access.")
			private := connector.ACL{{Kind: connector.ACLIdentity, Source: source, NativeID: "owner"}}
			if name == "widened current" {
				root.ACL = private
			}
			if _, err := l0.New(pool).Append(t.Context(), root); err != nil {
				t.Fatal(err)
			}
			doc, err := l1.Build(l1.Input{Root: root})
			if err != nil {
				t.Fatal(err)
			}
			doc, _, err = doc.WithBody(l1.Body{Summary: "Source access.", OutcomeKind: l1.OutcomeNone})
			if err != nil {
				t.Fatal(err)
			}
			want := l1.ErrUnsafeACL
			switch name {
			case "unchanged":
				want = nil
			case "missing provenance":
				doc.L0Refs = []string{connector.EventID(source, "unknown")}
			case "retracted":
				tomb := fake.NewEvent(connector.KindTombstone, "tombstone", "")
				tomb.Payload.Target = root.Payload.Artifact
				if _, err := l0.New(pool).Append(t.Context(), tomb); err != nil {
					t.Fatal(err)
				}
			default:
				current := root
				current.NativeID += "@new"
				current.Payload.Revision = &connector.Revision{Token: "new", EditedAt: root.Time.Add(time.Hour)}
				current.ACL = private
				if name == "widened current" {
					current.ACL = connector.ACL{{Kind: connector.ACLPublic}}
					doc.ACL = current.ACL
				}
				if _, err := l0.New(pool).Append(t.Context(), current); err != nil {
					t.Fatal(err)
				}
				if name == "repaired subset" {
					doc.ACL = private
					want = nil
				}
				if name == "cross source" {
					doc.Source.System = source + "-derived"
					doc.ID = l1.DocID(doc.Source.System, doc.Source.NativeID)
				}
				if name == "later page" {
					for i := range 129 {
						safe := doc
						safe.Source.NativeID = fmt.Sprintf("%03d", i)
						safe.ID = l1.DocID(source, safe.Source.NativeID)
						safe.ACL = private
						if _, err := l1.New(pool).Put(t.Context(), safe); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if _, err := l1.New(pool).Put(t.Context(), doc); err != nil {
				t.Fatal(err)
			}
			err = l1.New(pool).VerifySourceACLs(t.Context(), []string{source})
			if !errors.Is(err, want) {
				t.Fatalf("VerifySourceACLs = %v, want %v", err, want)
			}
		})
	}
}
