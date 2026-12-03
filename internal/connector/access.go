package connector

import (
	"encoding/json"
	"fmt"
)

// AccessModel says what a connector's artifact ids prove about where its
// artifacts are held, so that a routine event can be told from one that changes
// who may read something (docs/connector-contract.md#access-claims).
type AccessModel struct {
	// Domain names the sources whose artifacts share identity or inherit access
	// lists from each other. Empty is this source alone.
	Domain string
	// Placed means an artifact id names one container forever: no revision of it
	// is ever emitted in another one.
	Placed bool
}

// AccessRef names one held artifact.
type AccessRef struct {
	Source, Container, Artifact string
}

// AccessClaim is the access one accepted request will give one artifact when it
// is replayed. Exactly one of ACL and Inherits is set.
type AccessClaim struct {
	AccessRef
	// ACL is the list the event carries.
	ACL ACL
	// Inherits names the artifact whose current list the event will carry.
	Inherits *AccessRef
	// Propagates means replay also gives the list to everything else held in the
	// container by any source of the domain.
	Propagates bool
}

// AccessClaimer is implemented by a connector that can say, from a validated
// request alone, which access its replay will give. It reads nothing and grants
// nothing: the caller compares a claim with authoritative evidence, and a
// connector without claims has every acceptance treated as a change of access.
// A deletion makes no claim.
type AccessClaimer interface {
	AccessModel() AccessModel
	// AcceptedAccess answers for this connector's own acceptance kind. An error
	// or no claims means the access cannot be told before replay.
	AcceptedAccess(caller string, raw []byte) ([]AccessClaim, error)
}

// ClaimEvents claims the access of normalized events. An event that retracts
// anything has none.
func ClaimEvents(events ...Event) ([]AccessClaim, error) {
	claims := make([]AccessClaim, 0, len(events))
	for _, ev := range events {
		for _, kind := range []Kind{ev.Kind, ev.Payload.BaseKind} {
			if kind == KindTombstone || kind == KindDeletion {
				return nil, fmt.Errorf("%w: a %s makes no access claim", ErrInvalidEvent, kind)
			}
		}
		if ev.Payload.Target != "" || len(ev.ACL) == 0 || ev.Payload.Artifact == "" || ev.Payload.Container.NativeID == "" {
			return nil, fmt.Errorf("%w: no access claim", ErrInvalidEvent)
		}
		claims = append(claims, AccessClaim{
			AccessRef: AccessRef{Source: ev.Source, Container: ev.Payload.Container.NativeID, Artifact: ev.Payload.Artifact},
			ACL:       ev.ACL,
		})
	}
	return claims, nil
}

// AccessDomain is the hosted sources whose access is proven together.
type AccessDomain struct {
	Name    string
	Placed  bool
	Sources []string
}

func (h *hosted) accessModel() (AccessClaimer, AccessModel, bool) {
	claimer, ok := h.conn.(AccessClaimer)
	if !ok {
		return nil, AccessModel{}, false
	}
	model := claimer.AccessModel()
	if model.Domain == "" {
		model.Domain = "source:" + h.src.ID
	}
	return claimer, model, true
}

// AccessDomains lists the domains this runtime's connectors make claims in.
func (r *Runtime) AccessDomains() []AccessDomain {
	var out []AccessDomain
	at := map[string]int{}
	for _, h := range r.conns {
		_, model, ok := h.accessModel()
		if !ok {
			continue
		}
		i, seen := at[model.Domain]
		if !seen {
			i = len(out)
			at[model.Domain] = i
			out = append(out, AccessDomain{Name: model.Domain, Placed: model.Placed})
		}
		out[i].Placed = out[i].Placed && model.Placed
		out[i].Sources = append(out[i].Sources, h.src.ID)
	}
	return out
}

// AcceptedAccess returns the access claims of one validated accepted request and
// the domain they belong to. It reports false when the source's connector is not
// hosted here or makes no claim about the request.
func (r *Runtime) AcceptedAccess(source, kind, caller string, payload []byte) (string, []AccessClaim, bool) {
	for _, h := range r.conns {
		if h.src.ID != source {
			continue
		}
		claimer, model, ok := h.accessModel()
		if !ok {
			return "", nil, false
		}
		var claims []AccessClaim
		var err error
		if kind == "ingest.event" {
			var ev Event
			if err = json.Unmarshal(payload, &ev); err == nil && ev.Source == source {
				claims, err = ClaimEvents(ev)
			}
		} else {
			claims, err = claimer.AcceptedAccess(caller, payload)
		}
		return model.Domain, claims, err == nil && len(claims) != 0
	}
	return "", nil, false
}
