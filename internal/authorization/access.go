package authorization

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/kpenfound/hearsay/internal/connector"
	"github.com/kpenfound/hearsay/internal/connector/ingress"
	"github.com/kpenfound/hearsay/internal/inbox"
)

const (
	accessNamespace = "authorization.access"
	accessClasses   = 1024
	accessArtifacts = 200000
	accessBuckets   = 256
	accessPerBucket = 256
	accessBucketMax = 2048
	accessAttempts  = 16
	accessRetired   = 64
	ambiguousClass  = -1
	accessSettling  = 5 * time.Second
)

var errNoProof = errors.New("access is not proven unchanged")

// AccessClaims answers for one accepted request from trusted connector code. It
// reports false when the access cannot be told before replay.
type AccessClaims func(env ingress.Envelope) (domain string, claims []connector.AccessClaim, ok bool)

type accessTrust struct {
	ID      string   `json:"id"`
	Sources []string `json:"sources"`
	Slot    int      `json:"slot,omitempty"`
	Stale   bool     `json:"stale,omitempty"`
}

type accessClass struct {
	Source    string `json:"source"`
	Container string `json:"container"`
	List      string `json:"list"`
	Held      int    `json:"held"`
}

type accessLedger struct {
	ID      string        `json:"id"`
	Placed  bool          `json:"placed,omitempty"`
	Tracked bool          `json:"tracked,omitempty"`
	Buckets uint32        `json:"buckets"`
	Classes []accessClass `json:"classes"`
}

type accessBucket struct {
	ID      string         `json:"id"`
	Members map[string]int `json:"members"`
}

// AccessInventory is the access a domain's sources hold in one authoritative
// snapshot. Artifacts are listed for the containers Tracks asks for; Complete
// means none was left out.
type AccessInventory struct {
	Lists     []AccessHeld
	Artifacts []AccessHeld
	Complete  bool
}

// AccessHeld is one access list and where current visible revisions carry it.
type AccessHeld struct {
	connector.AccessRef
	ACL connector.ACL
	// Count is how many artifacts of the container carry the list.
	Count int
}

// MaxAccessArtifacts bounds the artifacts proven one by one in a domain.
const MaxAccessArtifacts = accessArtifacts

// TracksArtifacts returns the containers whose artifacts must be proven one by
// one, or all of them when artifact ids do not place an artifact.
func TracksArtifacts(domain connector.AccessDomain, lists []AccessHeld) (containers []connector.ContainerRef, all bool) {
	if !domain.Placed {
		return nil, true
	}
	held := map[connector.ContainerRef]map[string]bool{}
	for _, l := range lists {
		ref := connector.ContainerRef{Source: l.Source, NativeID: l.Container}
		if held[ref] == nil {
			held[ref] = map[string]bool{}
		}
		held[ref][accessList(l.ACL)] = true
	}
	for ref, of := range held {
		if len(of) > 1 {
			containers = append(containers, ref)
		}
	}
	slices.SortFunc(containers, func(a, b connector.ContainerRef) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.NativeID, b.NativeID))
	})
	return containers, false
}

func accessList(acl connector.ACL) string {
	entries := make([]string, 0, len(acl))
	for _, e := range acl {
		raw, _ := json.Marshal([]any{e.Kind, e.Source, e.NativeID, e.Containers})
		entries = append(entries, string(raw))
	}
	slices.Sort(entries)
	sum := sha256.Sum256([]byte(strings.Join(slices.Compact(entries), "\n")))
	return hex.EncodeToString(sum[:16])
}

func accessKey(domain string, slot int) string {
	sum := sha256.Sum256([]byte(domain))
	return fmt.Sprintf("%s.%d", hex.EncodeToString(sum[:16]), slot)
}

func bucketKey(domain string, slot int, bucket uint32) string {
	return fmt.Sprintf("%s.%d", accessKey(domain, slot), bucket)
}

func (l *accessLedger) member(ref connector.AccessRef) (name string, bucket uint32) {
	identity := ref.Artifact
	if l.Placed {
		identity = ref.Source + "\x00" + ref.Artifact
	}
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:8]), binary.BigEndian.Uint32(sum[:4]) % l.Buckets
}

func (l *accessLedger) in(source, container string) []int {
	var out []int
	for i, c := range l.Classes {
		if c.Source == source && c.Container == container {
			out = append(out, i)
		}
	}
	return out
}

type accessMembers interface {
	lookup(ctx context.Context, bucket uint32, name string) (class int, held bool, err error)
}

type accessVerdict struct {
	class  *accessClass
	name   string
	bucket uint32
	index  int
	record bool
}

func (l *accessLedger) judge(ctx context.Context, claim connector.AccessClaim, members accessMembers) (accessVerdict, error) {
	held := l.in(claim.Source, claim.Container)
	var list string
	switch {
	case claim.Inherits != nil && len(claim.ACL) == 0:
		from := l.in(claim.Inherits.Source, claim.Inherits.Container)
		name, bucket := l.member(*claim.Inherits)
		class, ok, err := members.lookup(ctx, bucket, name)
		switch {
		case err != nil:
			return accessVerdict{}, err
		case ok && slices.Contains(from, class):
			list = l.Classes[class].List
		case !ok && l.Placed && len(from) == 1:
			list = l.Classes[from[0]].List
		default:
			return accessVerdict{}, errNoProof
		}
	case claim.Inherits == nil && len(claim.ACL) != 0:
		list = accessList(claim.ACL)
	default:
		return accessVerdict{}, errNoProof
	}
	if claim.Propagates && slices.ContainsFunc(l.Classes, func(c accessClass) bool { return c.Container == claim.Container && c.List != list }) {
		return accessVerdict{}, errNoProof
	}
	verdict := accessVerdict{index: slices.IndexFunc(held, func(i int) bool { return l.Classes[i].List == list })}
	if verdict.index >= 0 {
		verdict.index = held[verdict.index]
	} else {
		if len(held) != 0 || len(l.Classes) >= accessClasses {
			return accessVerdict{}, errNoProof
		}
		verdict.index = len(l.Classes)
		verdict.class = &accessClass{Source: claim.Source, Container: claim.Container, List: list}
	}
	verdict.name, verdict.bucket = l.member(claim.AccessRef)
	class, ok, err := members.lookup(ctx, verdict.bucket, verdict.name)
	if err != nil {
		return accessVerdict{}, err
	}
	if ok && class != verdict.index {
		return accessVerdict{}, errNoProof
	}
	switch {
	case l.Placed && len(held) < 2:
	case l.Tracked:
		verdict.record = !ok
	case slices.ContainsFunc(l.Classes, func(c accessClass) bool { return c.List != list }):
		return accessVerdict{}, errNoProof
	}
	return verdict, nil
}

func (l *accessLedger) change(ctx context.Context, claim connector.AccessClaim, members accessMembers) (accessVerdict, error) {
	held := l.in(claim.Source, claim.Container)
	if claim.Propagates || len(held) == 0 || (!l.Placed && !l.Tracked) {
		return accessVerdict{}, errNoProof
	}
	verdict := accessVerdict{index: ambiguousClass, record: true}
	verdict.name, verdict.bucket = l.member(claim.AccessRef)
	class, ok, err := members.lookup(ctx, verdict.bucket, verdict.name)
	if err != nil {
		return accessVerdict{}, err
	}
	if !l.Placed && ok {
		if class == ambiguousClass {
			return accessVerdict{}, errNoProof
		}
		if !slices.Contains(held, class) {
			held = append(held, class)
		}
	}
	for _, i := range held {
		l.Classes[i].Held--
		if l.Classes[i].Held < 1 {
			return accessVerdict{}, errNoProof
		}
	}
	return verdict, nil
}

func (a Authority) invalidateAccess(ctx context.Context, s *state, scope string, kind Kind, kept string) ([]inbox.Change, error) {
	if kind == Processing {
		return nil, nil
	}
	source, _, _ := strings.Cut(scope, "/")
	var changes []inbox.Change
	for domain, trust := range s.Access {
		if domain == kept || (scope != "*" && !slices.Contains(trust.Sources, source)) {
			continue
		}
		head, err := a.Backend.LoadState(ctx, accessNamespace, accessKey(domain, trust.Slot))
		if err != nil {
			return nil, fmt.Errorf("loading proven access: %w", err)
		}
		changes = append(changes, inbox.Change{Namespace: accessNamespace, Key: accessKey(domain, trust.Slot), Expected: head.Version, Data: []byte("{}")})
		delete(s.Access, domain)
	}
	return changes, nil
}

func (a Authority) loadLedger(ctx context.Context, domain string, trust accessTrust) (accessLedger, uint64, error) {
	raw, err := a.Backend.LoadState(ctx, accessNamespace, accessKey(domain, trust.Slot))
	if err != nil {
		return accessLedger{}, 0, fmt.Errorf("loading proven access: %w", err)
	}
	var l accessLedger
	if raw.Version == 0 {
		return l, 0, errNoProof
	}
	if err := json.Unmarshal(raw.Data, &l); err != nil {
		return l, 0, fmt.Errorf("decoding proven access: %w", err)
	}
	if l.ID != trust.ID || l.Buckets == 0 {
		return l, 0, errNoProof
	}
	return l, raw.Version, nil
}

type durableMembers struct {
	a       Authority
	domain  string
	trust   accessTrust
	buckets map[uint32]*durableBucket
}

type durableBucket struct {
	accessBucket
	version uint64
	changed bool
}

func (m *durableMembers) load(ctx context.Context, bucket uint32) (*durableBucket, error) {
	if b := m.buckets[bucket]; b != nil {
		return b, nil
	}
	raw, err := m.a.Backend.LoadState(ctx, accessNamespace, bucketKey(m.domain, m.trust.Slot, bucket))
	if err != nil {
		return nil, fmt.Errorf("loading proven artifacts: %w", err)
	}
	b := &durableBucket{accessBucket: accessBucket{ID: m.trust.ID, Members: map[string]int{}}, version: raw.Version}
	if raw.Version != 0 {
		var stored accessBucket
		if err := json.Unmarshal(raw.Data, &stored); err != nil {
			return nil, fmt.Errorf("decoding proven artifacts: %w", err)
		}
		if stored.ID == m.trust.ID && stored.Members != nil {
			b.accessBucket = stored
		}
	}
	m.buckets[bucket] = b
	return b, nil
}

func (m *durableMembers) lookup(ctx context.Context, bucket uint32, name string) (int, bool, error) {
	b, err := m.load(ctx, bucket)
	if err != nil {
		return 0, false, err
	}
	class, ok := b.Members[name]
	return class, ok, nil
}

func (m *durableMembers) record(ctx context.Context, v accessVerdict) error {
	if !v.record {
		return nil
	}
	b, err := m.load(ctx, v.bucket)
	if err != nil {
		return err
	}
	if _, ok := b.Members[v.name]; !ok && len(b.Members) >= accessBucketMax {
		return errNoProof
	}
	b.Members[v.name] = v.index
	b.changed = true
	return nil
}

func (m *durableMembers) changes(l accessLedger, version uint64, headChanged bool) ([]inbox.Change, error) {
	head := inbox.Change{Namespace: accessNamespace, Key: accessKey(m.domain, m.trust.Slot), Expected: version, CheckOnly: !headChanged}
	if headChanged {
		raw, err := json.Marshal(l)
		if err != nil {
			return nil, fmt.Errorf("encoding proven access: %w", err)
		}
		head.Data = raw
	}
	out := []inbox.Change{head}
	for bucket, b := range m.buckets {
		if !b.changed {
			continue
		}
		raw, err := json.Marshal(b.accessBucket)
		if err != nil {
			return nil, fmt.Errorf("encoding proven artifacts: %w", err)
		}
		out = append(out, inbox.Change{Namespace: accessNamespace, Key: bucketKey(m.domain, m.trust.Slot, bucket), Expected: b.version, Data: raw})
	}
	if len(out) > 100 {
		return nil, errNoProof
	}
	return out, nil
}

type proof struct {
	domain    string
	trust     accessTrust
	condition inbox.Change
}

func (a Authority) claimed(env ingress.Envelope, s state) (string, []connector.AccessClaim, accessTrust, error) {
	if a.Claims == nil || securityKind(env) != Ingestion {
		return "", nil, accessTrust{}, errNoProof
	}
	domain, claims, ok := a.Claims(env)
	if !ok || len(claims) == 0 {
		return "", nil, accessTrust{}, errNoProof
	}
	trust, ok := s.Access[domain]
	if !ok || !slices.Contains(trust.Sources, env.Source) {
		return "", nil, accessTrust{}, errNoProof
	}
	for _, claim := range claims {
		if !slices.Contains(trust.Sources, claim.Source) {
			return "", nil, accessTrust{}, errNoProof
		}
	}
	return domain, claims, trust, nil
}

func (a Authority) unchanged(ctx context.Context, env ingress.Envelope) (proof, error) {
	for range accessAttempts {
		s, _, err := a.load(ctx)
		if err != nil {
			return proof{}, err
		}
		if _, fenced := s.Pending[operationID(env)]; fenced {
			return proof{}, errNoProof
		}
		domain, claims, trust, err := a.claimed(env, s)
		if err != nil {
			return proof{}, err
		}
		l, version, err := a.loadLedger(ctx, domain, trust)
		if err != nil {
			return proof{}, err
		}
		members := &durableMembers{a: a, domain: domain, trust: trust, buckets: map[uint32]*durableBucket{}}
		classes := len(l.Classes)
		for _, claim := range claims {
			verdict, err := l.judge(ctx, claim, members)
			if err != nil {
				return proof{}, err
			}
			if verdict.class != nil {
				l.Classes = append(l.Classes, *verdict.class)
			}
			if err := members.record(ctx, verdict); err != nil {
				return proof{}, err
			}
		}
		changes, err := members.changes(l, version, len(l.Classes) != classes)
		if err != nil {
			return proof{}, err
		}
		out := proof{domain: domain, trust: trust, condition: inbox.Change{Namespace: accessNamespace, Key: accessKey(domain, trust.Slot), Expected: version, CheckOnly: true}}
		if len(changes) == 1 && changes[0].CheckOnly {
			return out, nil
		}
		result, err := a.Backend.Accept(ctx, inbox.Batch{Changes: changes})
		switch {
		case errors.Is(err, inbox.ErrConflict):
			continue
		case errors.Is(err, inbox.ErrInvalid) || errors.Is(err, inbox.ErrCapacity):
			return proof{}, errNoProof
		case err != nil:
			return proof{}, fmt.Errorf("recording accepted access: %w", err)
		}
		out.condition.Expected = result.Versions[0]
		return out, nil
	}
	return proof{}, errNoProof
}

func (a Authority) changed(ctx context.Context, env ingress.Envelope, s state) (string, []inbox.Change, error) {
	domain, claims, trust, err := a.claimed(env, s)
	if err != nil {
		return "", nil, err
	}
	l, version, err := a.loadLedger(ctx, domain, trust)
	if err != nil {
		return "", nil, err
	}
	members := &durableMembers{a: a, domain: domain, trust: trust, buckets: map[uint32]*durableBucket{}}
	for _, claim := range claims {
		verdict, err := l.change(ctx, claim, members)
		if err != nil {
			return "", nil, err
		}
		if err := members.record(ctx, verdict); err != nil {
			return "", nil, err
		}
	}
	changes, err := members.changes(l, version, true)
	if err != nil {
		return "", nil, err
	}
	trust.Stale = true
	s.Access[domain] = trust
	return domain, changes, nil
}

type heldMembers map[string]int

func (m heldMembers) lookup(_ context.Context, _ uint32, name string) (int, bool, error) {
	class, ok := m[name]
	return class, ok, nil
}

func (m heldMembers) record(v accessVerdict) {
	if v.record {
		m[v.name] = v.index
	}
}

func buildLedger(domain connector.AccessDomain, id string, inventory AccessInventory) (accessLedger, heldMembers, error) {
	l := accessLedger{ID: id, Placed: domain.Placed, Tracked: inventory.Complete, Classes: []accessClass{}}
	class := func(h AccessHeld) int {
		c := accessClass{Source: h.Source, Container: h.Container, List: accessList(h.ACL)}
		i := slices.IndexFunc(l.Classes, func(o accessClass) bool {
			return o.Source == c.Source && o.Container == c.Container && o.List == c.List
		})
		if i < 0 {
			l.Classes = append(l.Classes, c)
			i = len(l.Classes) - 1
		}
		return i
	}
	for _, h := range inventory.Lists {
		l.Classes[class(h)].Held += h.Count
	}
	if len(l.Classes) > accessClasses {
		return l, nil, errNoProof
	}
	members := heldMembers{}
	l.Buckets = uint32(min(accessBuckets, max(16, len(inventory.Artifacts)/accessPerBucket+1)))
	if l.Tracked {
		for _, h := range inventory.Artifacts {
			name, _ := l.member(h.AccessRef)
			i := class(h)
			if held, ok := members[name]; ok && held != i {
				i = ambiguousClass
			}
			members[name] = i
		}
	}
	return l, members, nil
}

// EstablishAccess records what an authoritative snapshot proves every domain
// without current proof holds, together with what its accepted and still unreplayed
// requests will hold. It runs in an admitted window after captured ingestion has
// committed, and reads nothing when every domain is proven. A domain with a
// deletion, re-sync, policy change or interrupted acceptance pending is left as it
// is for a later window.
func (a Authority) EstablishAccess(ctx context.Context, domains []connector.AccessDomain, claims AccessClaims,
	read func(context.Context, connector.AccessDomain) (AccessInventory, error), evidence []inbox.Change, ownership uint64) error {
	for _, domain := range domains {
		s, _, err := a.load(ctx)
		if err != nil {
			return err
		}
		if trust, proven := s.Access[domain.Name]; proven && !trust.Stale {
			continue
		}
		err = a.establish(ctx, domain, claims, read, evidence, ownership)
		if err != nil && !errors.Is(err, errNoProof) {
			return err
		}
	}
	return nil
}

func (a Authority) accountable(ctx context.Context, s state, domain connector.AccessDomain) error {
	for _, f := range s.Pending {
		source, _, _ := strings.Cut(f.Scope, "/")
		if f.Kind == Processing || (f.Scope != "*" && !slices.Contains(domain.Sources, source)) {
			continue
		}
		if f.Kind != Ingestion {
			return errNoProof
		}
		binding, err := a.Backend.LoadState(ctx, "authorization.accepted", f.ID)
		if err != nil {
			return fmt.Errorf("loading accepted source work: %w", err)
		}
		if binding.Version == 0 {
			return errNoProof
		}
	}
	return nil
}

func accepting(s state, domain connector.AccessDomain) bool {
	for _, r := range s.Active {
		if slices.Contains(domain.Sources, r.Source) {
			return true
		}
	}
	return false
}

func (a Authority) settled(ctx context.Context, domain connector.AccessDomain) (state, uint64, error) {
	waiting, cancel := context.WithTimeout(ctx, accessSettling)
	defer cancel()
	for {
		s, version, err := a.load(waiting)
		if err == nil && accepting(s, domain) {
			_, err = a.Backend.WaitState(waiting, namespace, key, version)
			if err == nil {
				continue
			}
		}
		if err != nil {
			if waiting.Err() != nil && ctx.Err() == nil {
				return state{}, 0, errNoProof
			}
			return state{}, 0, fmt.Errorf("waiting for source acceptances: %w", err)
		}
		return s, version, a.accountable(ctx, s, domain)
	}
}

func (a Authority) establish(ctx context.Context, domain connector.AccessDomain, claims AccessClaims,
	read func(context.Context, connector.AccessDomain) (AccessInventory, error), evidence []inbox.Change, ownership uint64) error {
	s, _, err := a.settled(ctx, domain)
	if err != nil {
		return err
	}
	inventory, err := read(ctx, domain)
	if err != nil {
		return err
	}
	id, err := NewID()
	if err != nil {
		return err
	}
	l, members, err := buildLedger(domain, id, inventory)
	if err != nil {
		return err
	}
	trust := accessTrust{ID: id, Sources: domain.Sources, Slot: 1 - s.Access[domain.Name].Slot}
	routine := map[string]bool{}
	folded, err := a.foldPending(ctx, domain, claims, &l, members, routine, 0)
	if err != nil {
		return err
	}
	if err := a.writeLedger(ctx, domain, trust, l, members, ownership); err != nil {
		return err
	}
	waiting, cancel := context.WithTimeout(ctx, accessSettling)
	defer cancel()
	for {
		s, version, err := a.settled(ctx, domain)
		if err != nil {
			return err
		}
		through, err := a.foldPending(ctx, domain, claims, &l, members, routine, folded)
		if err != nil {
			return err
		}
		if through != folded {
			folded = through
			if err := a.writeLedger(ctx, domain, trust, l, members, ownership); err != nil {
				return err
			}
		}
		if s.Access == nil {
			s.Access = map[string]accessTrust{}
		}
		s.Access[domain.Name] = trust
		retired, err := a.retireRoutine(ctx, &s, domain, routine)
		if err != nil {
			return err
		}
		err = a.saveAdmitted(ctx, version, s, append(slices.Clone(evidence), retired...), ownership)
		if err == nil {
			return a.retireRemaining(ctx, domain, trust, routine, len(retired), evidence, ownership)
		}
		if !errors.Is(err, inbox.ErrConflict) {
			return err
		}
		_, after, loadErr := a.load(ctx)
		if loadErr != nil {
			return loadErr
		}
		if after == version {
			return fmt.Errorf("access evidence changed: %w", err)
		}
		if waiting.Err() != nil {
			return errNoProof
		}
	}
}

func (a Authority) retireRoutine(ctx context.Context, s *state, domain connector.AccessDomain, routine map[string]bool) ([]inbox.Change, error) {
	for _, r := range s.Active {
		if !r.Append {
			return nil, nil
		}
	}
	var changes []inbox.Change
	for id, f := range s.Pending {
		source, _, _ := strings.Cut(f.Scope, "/")
		if f.Kind != Ingestion || !slices.Contains(domain.Sources, source) || s.Sources[id].Fence == f || len(changes) >= accessRetired {
			continue
		}
		binding, err := a.Backend.LoadState(ctx, "authorization.accepted", id)
		if err != nil {
			return nil, fmt.Errorf("loading accepted source work: %w", err)
		}
		var receipt accepted
		if json.Unmarshal(binding.Data, &receipt) != nil || !routine[receipt.Receipt] {
			continue
		}
		if s.Epoch == ^uint64(0) {
			return nil, ErrUnsafe
		}
		s.Epoch++
		delete(s.Pending, id)
		raw, err := json.Marshal(f)
		if err != nil {
			return nil, fmt.Errorf("encoding completed fence: %w", err)
		}
		changes = append(changes, inbox.Change{Namespace: "authorization.completed", Key: id, Data: raw})
	}
	return changes, nil
}

func (a Authority) retireRemaining(ctx context.Context, domain connector.AccessDomain, trust accessTrust, routine map[string]bool, retired int, evidence []inbox.Change, ownership uint64) error {
	for retired == accessRetired {
		s, version, err := a.load(ctx)
		if err != nil {
			return err
		}
		if s.Access[domain.Name].ID != trust.ID {
			return nil
		}
		changes, err := a.retireRoutine(ctx, &s, domain, routine)
		if err != nil || len(changes) == 0 {
			return err
		}
		err = a.saveAdmitted(ctx, version, s, append(slices.Clone(evidence), changes...), ownership)
		if errors.Is(err, inbox.ErrConflict) {
			if _, after, loadErr := a.load(ctx); loadErr != nil || after == version {
				return errors.Join(err, loadErr)
			}
			continue
		}
		if err != nil {
			return err
		}
		retired = len(changes)
	}
	return nil
}

func (a Authority) foldPending(ctx context.Context, domain connector.AccessDomain, claims AccessClaims, l *accessLedger, members heldMembers, routine map[string]bool, after uint64) (uint64, error) {
	stats, err := a.Backend.Stats(ctx)
	if err != nil {
		return 0, err
	}
	for {
		records, err := a.Backend.PendingThrough(ctx, stats.Sequence, after, 128)
		if err != nil {
			return 0, err
		}
		if len(records) == 0 {
			return stats.Sequence, nil
		}
		for _, record := range records {
			after = record.Receipt.Sequence
			if !strings.HasPrefix(record.Kind, "ingest.") {
				continue
			}
			env, err := ingress.Decode(record)
			if err != nil {
				return 0, err
			}
			if !slices.Contains(domain.Sources, env.Source) {
				continue
			}
			if claims == nil || securityKind(env) != Ingestion {
				return 0, errNoProof
			}
			name, accepted, ok := claims(env)
			if !ok || name != domain.Name {
				return 0, errNoProof
			}
			unchanged := true
			for _, claim := range accepted {
				if !slices.Contains(domain.Sources, claim.Source) {
					return 0, errNoProof
				}
				verdict, err := l.judge(ctx, claim, members)
				if errors.Is(err, errNoProof) {
					unchanged = false
					verdict, err = l.change(ctx, claim, members)
				}
				if err != nil {
					return 0, err
				}
				if verdict.class != nil {
					l.Classes = append(l.Classes, *verdict.class)
				}
				members.record(verdict)
			}
			routine[record.Receipt.ID] = unchanged && len(accepted) != 0
		}
	}
}

func (a Authority) writeLedger(ctx context.Context, domain connector.AccessDomain, trust accessTrust, l accessLedger, members heldMembers, ownership uint64) error {
	buckets := map[uint32]map[string]int{}
	for name, class := range members {
		raw, err := hex.DecodeString(name)
		if err != nil {
			return fmt.Errorf("encoding proven artifacts: %w", err)
		}
		bucket := binary.BigEndian.Uint32(raw) % l.Buckets
		if buckets[bucket] == nil {
			buckets[bucket] = map[string]int{}
		}
		buckets[bucket][name] = class
	}
	var batch []inbox.Change
	write := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := a.Backend.Accept(ctx, inbox.Batch{Fence: ownership, Changes: batch})
		batch = nil
		if errors.Is(err, inbox.ErrInvalid) || errors.Is(err, inbox.ErrCapacity) || errors.Is(err, inbox.ErrConflict) {
			return errNoProof
		}
		if err != nil {
			return fmt.Errorf("saving proven access: %w", err)
		}
		return nil
	}
	put := func(key string, value any) error {
		raw, err := json.Marshal(value)
		if err != nil {
			return fmt.Errorf("encoding proven access: %w", err)
		}
		current, err := a.Backend.LoadState(ctx, accessNamespace, key)
		if err != nil {
			return fmt.Errorf("loading proven access: %w", err)
		}
		batch = append(batch, inbox.Change{Namespace: accessNamespace, Key: key, Expected: current.Version, Data: raw})
		if len(batch) == 32 {
			return write()
		}
		return nil
	}
	for bucket, members := range buckets {
		if err := put(bucketKey(domain.Name, trust.Slot, bucket), accessBucket{ID: l.ID, Members: members}); err != nil {
			return err
		}
	}
	if err := put(accessKey(domain.Name, trust.Slot), l); err != nil {
		return err
	}
	return write()
}
