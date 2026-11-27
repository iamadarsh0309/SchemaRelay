package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

type Controller struct {
	Store         *Store
	Snapshots     *Snapshots
	Signer        ed25519.PrivateKey
	Outbound      Outbound
	Adapters      map[string]Adapter
	Fence         *uint64
	DesiredFile   string
	DiscoveryFile string
	Canary        bool
	notify        chan struct{}
	publishMu     sync.Mutex
}

func NewController(store *Store, snapshots *Snapshots, signer ed25519.PrivateKey, outbound Outbound, adapters map[string]Adapter) *Controller {
	return &Controller{Store: store, Snapshots: snapshots, Signer: signer, Outbound: outbound, Adapters: adapters, notify: make(chan struct{}, 1)}
}

func (c *Controller) Wake() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *Controller) Run(ctx context.Context, interval time.Duration, onError func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := c.Reconcile(ctx); err != nil && ctx.Err() == nil {
			onError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.notify:
		}
	}
}

func (c *Controller) ValidateService(s Service) error {
	if !identifier.MatchString(s.Tenant) || !identifier.MatchString(s.ID) || s.Version < 1 || c.Adapters[s.Protocol] == nil {
		return errors.New("tenant, service ID, supported protocol and positive version are required")
	}
	if _, err := c.Outbound.Validate(s.Source); err != nil {
		return err
	}
	if s.Protocol == "grpc" {
		grpcAdapter, ok := c.Adapters["grpc"].(*GRPC)
		if !ok {
			return errors.New("gRPC adapter unavailable")
		}
		if !grpcAdapter.Targets[s.Endpoint] || (s.Secondary != "" && !grpcAdapter.Targets[s.Secondary]) {
			return errors.New("gRPC target is not approved")
		}
	} else if _, err := c.Outbound.Validate(healthOrigin(s.Protocol, s.Endpoint)); err != nil {
		return err
	} else if s.Secondary != "" {
		if _, err := c.Outbound.Validate(healthOrigin(s.Protocol, s.Secondary)); err != nil {
			return err
		}
	}
	if s.Protocol != "grpc" && s.HealthPath != "" && (!strings.HasPrefix(s.HealthPath, "/") || hasDotSegment(s.HealthPath) || strings.ContainsAny(s.HealthPath, "?#")) {
		return errors.New("invalid health path")
	}
	if s.CacheTTL < 0 || s.CacheTTL > 3600 || s.Policy.MaxBytes < 0 || s.Policy.MaxBytes > maxBodyBytes ||
		s.Policy.MaxInFlight < 0 || s.Policy.RatePerMin < 0 {
		return errors.New("invalid policy limits")
	}
	return nil
}

func healthOrigin(protocol, endpoint string) string {
	if protocol == "trpc" {
		if target, ok := strings.CutPrefix(endpoint, "wss://"); ok {
			return "https://" + target
		}
		if target, ok := strings.CutPrefix(endpoint, "ws://"); ok {
			return "http://" + target
		}
	}
	return endpoint
}

func (c *Controller) Validate(ctx context.Context, s Service) ([]Tool, Report, error) {
	if err := c.ValidateService(s); err != nil {
		return nil, Report{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	report := Report{Source: s.Source, ObservedAt: time.Now().UTC(), Tools: []string{}, Gaps: []string{}, Drift: []string{}, MissingDescriptions: []string{}}
	if s.Owner == "" {
		report.Gaps = append(report.Gaps, "owner required")
	}
	if !validPolicy(s.Policy) {
		report.Gaps = append(report.Gaps, "role, scope, body, rate and concurrency policies required")
	}
	body, err := c.Outbound.Fetch(ctx, s.Source)
	if err != nil {
		report.Gaps = append(report.Gaps, "schema source unavailable")
		return nil, report, nil
	}
	report.SourceAvailable = true
	a := c.Adapters[s.Protocol]
	tools, err := a.Describe(ctx, s, body)
	if err != nil {
		report.Gaps = append(report.Gaps, "schema cannot be compiled: "+err.Error())
		return nil, report, nil
	}
	report.HealthReady = a.CheckHealth(ctx, s)
	if !report.HealthReady {
		report.Gaps = append(report.Gaps, "upstream health check failed or unavailable")
	}
	for _, t := range tools {
		report.Tools = append(report.Tools, t.Name)
		if t.Description == "" {
			report.MissingDescriptions = append(report.MissingDescriptions, t.Name)
		}
	}
	return tools, report, nil
}

func validPolicy(p Policy) bool {
	return len(p.Roles) > 0 && len(p.Scopes) > 0 && p.MaxBytes > 0 && p.MaxInFlight > 0 && p.RatePerMin > 0
}

func (c *Controller) Reconcile(ctx context.Context) error {
	if c.DesiredFile != "" {
		if err := c.importDesired(ctx); err != nil {
			return err
		}
	}
	if c.DiscoveryFile != "" {
		c.runDiscovery(ctx)
	}
	state, err := c.Store.Read(ctx)
	if err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(state.Services)) {
		service := state.Services[key]
		tools, report, err := c.Validate(ctx, service)
		if err != nil {
			return err
		}
		_, err = c.Store.Update(ctx, nil, c.Fence, Event{Tenant: service.Tenant, Object: key, Action: "reconcile", Outcome: "observed"}, func(next *State) error {
			if !reflect.DeepEqual(service, next.Services[key]) {
				return ErrConflict
			}
			reconcileService(next, service, tools, report, c.Canary)
			return nil
		})
		if err != nil && !errors.Is(err, ErrConflict) {
			return err
		}
	}
	if c.Canary {
		if err := c.advanceTrials(ctx); err != nil {
			return err
		}
	}
	return c.Publish(ctx)
}

func (c *Controller) importDesired(ctx context.Context) error {
	raw, err := os.ReadFile(c.DesiredFile)
	if err != nil {
		return err
	}
	var desired struct {
		Services []Service `json:"services"`
	}
	if err := json.Unmarshal(raw, &desired); err != nil {
		return err
	}
	services := make(map[string]Service, len(desired.Services))
	for _, s := range desired.Services {
		if err := c.ValidateService(s); err != nil {
			return err
		}
		if _, ok := services[s.Key()]; ok {
			return fmt.Errorf("duplicate desired service %s", s.Key())
		}
		services[s.Key()] = s
	}
	current, err := c.Store.Read(ctx)
	if err != nil {
		return err
	}
	observed := maps.Clone(current.Discovered)
	for key := range observed {
		if _, managed := services[key]; managed {
			delete(observed, key)
			continue
		}
		if service, exists := current.Services[key]; exists {
			services[key] = service
		}
	}
	if reflect.DeepEqual(current.Services, services) && reflect.DeepEqual(current.Discovered, observed) {
		return nil
	}
	_, err = c.Store.Update(ctx, &current.Revision, c.Fence, Event{Action: "git-import", Outcome: "accepted", Object: hash(raw)}, func(s *State) error {
		s.Services = services
		s.Discovered = observed
		for id, t := range s.Tools {
			if _, ok := services[t.Service.Key()]; !ok {
				t.State = "quarantined"
				s.Tools[id] = t
			}
		}
		return nil
	})
	return err
}

func reconcileService(next *State, service Service, tools []Tool, report Report, canary bool) {
	previous := next.Reports[service.Key()]
	if !report.SourceAvailable {
		report.Tools = previous.Tools
		report.Drift = previous.Drift
		report.MissingDescriptions = previous.MissingDescriptions
	}
	if report.SourceAvailable && tools == nil {
		for id, old := range next.Tools {
			if old.Service.Key() == service.Key() && old.State == "enabled" {
				old.State = "quarantined"
				next.Tools[id] = old
				delete(next.Trials, id)
				report.Drift = append(report.Drift, old.Name+":unreadable")
			}
		}
	}
	if tools != nil {
		seen := make(map[string]bool)
		for _, fresh := range tools {
			id := fresh.Key()
			seen[id] = true
			if old, ok := next.Tools[id]; ok {
				fresh.State, fresh.Deprecated, fresh.Sunset = old.State, old.Deprecated, old.Sunset
				if old.State == "enabled" && (!reflect.DeepEqual(old.Service, fresh.Service) || old.Digest != fresh.Digest) {
					if reflect.DeepEqual(old.Service, fresh.Service) && compatible(old, fresh) {
						report.Drift = append(report.Drift, fresh.Name+":compatible")
						if canary && fresh.Shape == "unary" {
							if next.Trials == nil {
								next.Trials = make(map[string]Trial)
							}
							if next.Rejected[id] != fresh.Digest {
								if trial, ok := next.Trials[id]; !ok || trial.Tool.Digest != fresh.Digest {
									next.Trials[id] = Trial{Tool: fresh, Percent: 5, Since: report.ObservedAt}
								}
							} else {
								delete(next.Trials, id)
							}
							continue
						}
					} else {
						fresh.State = "quarantined"
						report.Drift = append(report.Drift, fresh.Name+":breaking")
					}
				}
			}
			delete(next.Trials, id)
			next.Tools[id] = fresh
		}
		for id, old := range next.Tools {
			if old.Service.Key() == service.Key() && !seen[id] {
				delete(next.Trials, id)
				if old.MissingSince != nil && report.ObservedAt.Sub(*old.MissingSince) >= 7*24*time.Hour {
					delete(next.Tools, id)
					continue
				}
				if old.MissingSince == nil {
					old.MissingSince = &report.ObservedAt
				}
				old.State = "quarantined"
				next.Tools[id] = old
				report.Drift = append(report.Drift, old.Name+":removed")
			}
		}
	}
	slices.Sort(report.Drift)
	next.Reports[service.Key()] = report
}

func compatible(old, next Tool) bool {
	if old.Method != next.Method || old.Path != next.Path || old.MediaType != next.MediaType ||
		old.Shape != next.Shape || !sameJSON(old.Output, next.Output) ||
		string(old.Descriptor) != string(next.Descriptor) {
		return false
	}
	for _, p := range old.Parameters {
		if !slices.Contains(next.Parameters, p) {
			return false
		}
	}
	a := make(map[string]any)
	b := make(map[string]any)
	if decodeSchemaJSON(old.Input, &a) != nil || decodeSchemaJSON(next.Input, &b) != nil {
		return false
	}
	return additiveObject(a, b)
}

func sameJSON(a, b []byte) bool {
	if bytes.Equal(a, b) {
		return true
	}
	var left, right any
	return decodeSchemaJSON(a, &left) == nil && decodeSchemaJSON(b, &right) == nil && reflect.DeepEqual(left, right)
}

func decodeSchemaJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(target)
}

func additiveObject(a, b map[string]any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if a["type"] != "object" || b["type"] != "object" ||
		a["additionalProperties"] != false || b["additionalProperties"] != false {
		return false
	}
	ap, aOK := a["properties"].(map[string]any)
	bp, bOK := b["properties"].(map[string]any)
	if !aOK || !bOK {
		return false
	}
	a, b = maps.Clone(a), maps.Clone(b)
	delete(a, "properties")
	delete(b, "properties")
	if !reflect.DeepEqual(a, b) {
		return false
	}
	for key, av := range ap {
		bv, exists := bp[key]
		if !exists {
			return false
		}
		if !reflect.DeepEqual(av, bv) {
			ao, aOK := av.(map[string]any)
			bo, bOK := bv.(map[string]any)
			if !aOK || !bOK || !additiveObject(ao, bo) {
				return false
			}
		}
	}
	return true
}

func (c *Controller) Publish(ctx context.Context) error {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	state, err := c.Store.Read(ctx)
	if err != nil {
		return err
	}
	if c.Fence != nil && state.Fence != *c.Fence {
		return ErrConflict
	}
	now := time.Now()
	envelope, err := Seal(state, c.Signer, now)
	if err != nil {
		return err
	}
	if err := c.Store.Publish(ctx, state.Revision, c.Fence, envelope); err != nil {
		return err
	}
	return c.Snapshots.Install(envelope, now)
}

func (c *Controller) FenceWorker(ctx context.Context) error {
	next, err := c.Store.Update(ctx, nil, nil, Event{Action: "lease", Outcome: "acquired"}, func(s *State) error {
		s.Fence++
		return nil
	})
	if err != nil {
		return fmt.Errorf("acquiring fence: %w", err)
	}
	c.Fence = &next.Fence
	return nil
}
