package gateway

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrConflict = errors.New("registry revision changed")
	ErrMissing  = errors.New("object not found")
	identifier  = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
)

type Policy struct {
	Roles       []string `json:"roles"`
	Scopes      []string `json:"scopes"`
	MaxBytes    int64    `json:"maxBytes"`
	RatePerMin  int      `json:"ratePerMinute"`
	MaxInFlight int      `json:"maxInFlight"`
	DeniedText  []string `json:"deniedText,omitempty"`
}

type Service struct {
	Tenant     string `json:"tenant"`
	ID         string `json:"id"`
	Owner      string `json:"owner"`
	Protocol   string `json:"protocol"`
	Source     string `json:"source"`
	Endpoint   string `json:"endpoint"`
	Secondary  string `json:"secondary,omitempty"`
	HealthPath string `json:"healthPath,omitempty"`
	Version    int    `json:"version"`
	HighRisk   bool   `json:"highRisk,omitempty"`
	CacheTTL   int    `json:"cacheTtlSeconds,omitempty"`
	Async      bool   `json:"async,omitempty"`
	Policy     Policy `json:"policy"`
}

func (s Service) Key() string { return s.Tenant + "/" + s.ID + fmt.Sprintf("/v%d", s.Version) }

type Parameter struct {
	Name     string `json:"name"`
	Location string `json:"location"`
	Style    string `json:"style,omitempty"`
	Explode  bool   `json:"explode,omitempty"`
}

type Tool struct {
	Name         string          `json:"name"`
	Operation    string          `json:"operation"`
	Description  string          `json:"description,omitempty"`
	Service      Service         `json:"service"`
	Input        json.RawMessage `json:"inputSchema"`
	Output       json.RawMessage `json:"outputSchema,omitempty"`
	Method       string          `json:"method,omitempty"`
	Path         string          `json:"path"`
	Parameters   []Parameter     `json:"parameters,omitempty"`
	MediaType    string          `json:"mediaType,omitempty"`
	Shape        string          `json:"shape"`
	Descriptor   []byte          `json:"descriptor,omitempty"`
	Digest       string          `json:"digest"`
	State        string          `json:"state"`
	Deprecated   string          `json:"deprecationNotice,omitempty"`
	Sunset       *time.Time      `json:"sunsetAt,omitempty"`
	MissingSince *time.Time      `json:"missingSince,omitempty"`
}

func (t Tool) Key() string { return t.Service.Tenant + "/" + t.Name }

type Proposal struct {
	ID       string `json:"id"`
	Tool     string `json:"tool"`
	Digest   string `json:"digest"`
	Proposer string `json:"proposer"`
	State    string `json:"state"`
}

type Report struct {
	Source              string    `json:"source"`
	ObservedAt          time.Time `json:"observedAt"`
	Tools               []string  `json:"tools"`
	MissingDescriptions []string  `json:"missingDescriptions"`
	Gaps                []string  `json:"gaps"`
	Drift               []string  `json:"drift"`
	HealthReady         bool      `json:"healthReady"`
	SourceAvailable     bool      `json:"sourceAvailable"`
}

type State struct {
	Revision   uint64              `json:"revision"`
	Fence      uint64              `json:"fence"`
	Services   map[string]Service  `json:"services"`
	Tools      map[string]Tool     `json:"tools"`
	Revoked    map[string]bool     `json:"revoked"`
	Reports    map[string]Report   `json:"reports"`
	Proposals  map[string]Proposal `json:"proposals"`
	Discovered map[string]string   `json:"discovered,omitempty"`
	CacheEpoch map[string]uint64   `json:"cacheEpoch,omitempty"`
	Trials     map[string]Trial    `json:"trials,omitempty"`
	Rejected   map[string]string   `json:"rejectedCanaries,omitempty"`
}

func NewState() State {
	return State{
		Services: make(map[string]Service), Tools: make(map[string]Tool),
		Revoked: make(map[string]bool), Reports: make(map[string]Report),
		Proposals: make(map[string]Proposal), Discovered: make(map[string]string), CacheEpoch: make(map[string]uint64),
	}
}

type Snapshot struct {
	Revision uint64           `json:"revision"`
	IssuedAt time.Time        `json:"issuedAt"`
	Tools    map[string]Tool  `json:"tools"`
	Trials   map[string]Trial `json:"trials,omitempty"`
}

type Envelope struct {
	Payload   []byte `json:"payload"`
	Signature []byte `json:"signature"`
}

func Seal(state State, key ed25519.PrivateKey, now time.Time) (Envelope, error) {
	tools := make(map[string]Tool)
	for id, tool := range state.Tools {
		if tool.State == "enabled" && !state.Revoked[id] {
			tools[id] = tool
		}
	}
	trials := make(map[string]Trial)
	for id, trial := range state.Trials {
		if base, ok := tools[id]; ok {
			trial.Tool.Deprecated, trial.Tool.Sunset = base.Deprecated, base.Sunset
			trials[id] = trial
		}
	}
	payload, err := json.Marshal(Snapshot{Revision: state.Revision, IssuedAt: now.UTC(), Tools: tools, Trials: trials})
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{Payload: payload, Signature: ed25519.Sign(key, payload)}, nil
}

type Snapshots struct {
	key     ed25519.PublicKey
	maxAge  time.Duration
	mu      sync.Mutex
	current atomic.Pointer[Snapshot]
}

func NewSnapshots(key ed25519.PublicKey, maxAge time.Duration) *Snapshots {
	return &Snapshots{key: key, maxAge: maxAge}
}

func (s *Snapshots) Install(envelope Envelope, now time.Time) error {
	if !ed25519.Verify(s.key, envelope.Payload, envelope.Signature) {
		return errors.New("invalid snapshot signature")
	}
	var snapshot Snapshot
	if err := json.Unmarshal(envelope.Payload, &snapshot); err != nil {
		return err
	}
	if snapshot.IssuedAt.After(now.Add(time.Minute)) || now.Sub(snapshot.IssuedAt) > s.maxAge {
		return errors.New("snapshot outside validity period")
	}
	for id, t := range snapshot.Tools {
		if id != t.Key() || t.State != "enabled" {
			return errors.New("invalid snapshot tool")
		}
		if _, err := compileSchema(t.Input); err != nil {
			return fmt.Errorf("%s input: %w", id, err)
		}
	}
	for id, trial := range snapshot.Trials {
		base, ok := snapshot.Tools[id]
		if !ok || id != trial.Tool.Key() || trial.Tool.State != "enabled" ||
			(trial.Percent != 5 && trial.Percent != 25) || !compatible(base, trial.Tool) {
			return errors.New("invalid canary tool")
		}
		if _, err := compileSchema(trial.Tool.Input); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if current := s.current.Load(); current != nil &&
		(snapshot.Revision < current.Revision || (snapshot.Revision == current.Revision && !snapshot.IssuedAt.After(current.IssuedAt))) {
		return nil
	}
	s.current.Store(&snapshot)
	return nil
}

func (s *Snapshots) Load(now time.Time) *Snapshot {
	current := s.current.Load()
	if current != nil && now.Sub(current.IssuedAt) <= s.maxAge {
		return current
	}
	return nil
}

func hash(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func copyState(s State) State {
	s.Services = maps.Clone(s.Services)
	s.Tools = maps.Clone(s.Tools)
	s.Revoked = maps.Clone(s.Revoked)
	s.Reports = maps.Clone(s.Reports)
	s.Proposals = maps.Clone(s.Proposals)
	s.Discovered = maps.Clone(s.Discovered)
	s.CacheEpoch = maps.Clone(s.CacheEpoch)
	s.Trials = maps.Clone(s.Trials)
	s.Rejected = maps.Clone(s.Rejected)
	return s
}

func sortedTools(tools map[string]Tool) []Tool {
	out := make([]Tool, 0, len(tools))
	for _, id := range slices.Sorted(maps.Keys(tools)) {
		out = append(out, tools[id])
	}
	return out
}
