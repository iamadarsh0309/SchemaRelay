package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type rateWindow struct {
	minute int64
	calls  int
	active int
}

type cacheEntry struct {
	result  Result
	expires time.Time
}

type circuit struct {
	failures int
	until    time.Time
	probing  bool
}

type Engine struct {
	Store        *Store
	Snapshots    *Snapshots
	Adapters     map[string]Adapter
	Runtime      *Runtime
	EventSources map[string]EventSource
	mu           sync.Mutex
	quota        map[string]rateWindow
	cache        map[string]cacheEntry
	circuits     map[string]circuit
	schemas      map[string]*jsonschema.Schema
	streams      map[string]*Handle
	metrics      *Metrics
}

func NewEngine(store *Store, snapshots *Snapshots, adapters map[string]Adapter) *Engine {
	return &Engine{Store: store, Snapshots: snapshots, Adapters: adapters,
		quota: make(map[string]rateWindow), cache: make(map[string]cacheEntry), circuits: make(map[string]circuit),
		schemas: make(map[string]*jsonschema.Schema), streams: make(map[string]*Handle), metrics: NewMetrics()}
}

func (e *Engine) Visible(ctx context.Context, principal Identity, tool Tool) bool {
	if !policyAllows(principal, tool) || (tool.Sunset != nil && !time.Now().Before(*tool.Sunset)) {
		return false
	}
	denied, err := e.Store.Denied(ctx, tool.Key())
	return err == nil && !denied
}

func (e *Engine) ValidateArgs(t Tool, args map[string]any) string {
	raw, err := json.Marshal(args)
	if err != nil || int64(len(raw)) > t.Service.Policy.MaxBytes {
		return "REQUEST_LIMIT"
	}
	if matchesDenyText(raw, t.Service.Policy.DeniedText) {
		return "CONTENT_BLOCKED"
	}
	schema, err := e.schema(t.Input)
	if err != nil {
		return "SCHEMA_UNAVAILABLE"
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil || schema.Validate(value) != nil {
		return "INVALID_ARGUMENT"
	}
	return ""
}

func (e *Engine) schema(raw json.RawMessage) (*jsonschema.Schema, error) {
	key := hash(raw)
	e.mu.Lock()
	schema := e.schemas[key]
	e.mu.Unlock()
	if schema != nil {
		return schema, nil
	}
	schema, err := compileSchema(raw)
	if err == nil {
		e.mu.Lock()
		if len(e.schemas) >= 2048 {
			clear(e.schemas)
		}
		e.schemas[key] = schema
		e.mu.Unlock()
	}
	return schema, err
}

func matchesDenyText(raw []byte, terms []string) bool {
	// Match decoded strings so wire escaping cannot bypass text inspection.
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return true
	}
	return deniedValue(value, terms)
}

func deniedValue(v any, terms []string) bool {
	switch x := v.(type) {
	case string:
		for _, term := range terms {
			if term != "" && strings.Contains(strings.ToLower(x), strings.ToLower(term)) {
				return true
			}
		}
	case map[string]any:
		for key, value := range x {
			if deniedValue(key, terms) || deniedValue(value, terms) {
				return true
			}
		}
	case []any:
		for _, value := range x {
			if deniedValue(value, terms) {
				return true
			}
		}
	}
	return false
}

type CallOptions struct {
	DryRun         bool
	BypassCache    bool
	Timeout        time.Duration
	Job            bool
	ExpectedDigest string
}

func opaqueID() string {
	var raw [16]byte
	rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

func (e *Engine) Call(ctx context.Context, p Identity, tenant, name string, args map[string]any, options CallOptions) (out Result) {
	start := time.Now()
	ctx, end := e.metrics.Start(ctx, "gateway.tool")
	defer end()
	trace := opaqueID()
	event := Event{Subject: hash(p.Subject), Tenant: tenant, Object: name, Trace: trace, Action: "policy"}
	snap := e.Snapshots.Load(start)
	if snap == nil {
		return failure("gateway", "SNAPSHOT_UNAVAILABLE", true)
	}
	event.Revision = snap.Revision
	t, ok := snap.ToolFor(tenant+"/"+name, p)
	if !ok || !e.Visible(ctx, p, t) || (options.ExpectedDigest != "" && options.ExpectedDigest != t.Digest) {
		event.Outcome = "denied"
		_ = e.Store.Audit(ctx, event)
		return failure("gateway", "TOOL_UNAVAILABLE", false)
	}
	if args == nil {
		args = map[string]any{}
	}
	timeoutLimit := 30 * time.Second
	if options.Job {
		timeoutLimit = jobBudget
	}
	if options.Timeout <= 0 || options.Timeout > timeoutLimit {
		options.Timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, options.Timeout)
	defer cancel()
	event.Outcome = e.ValidateArgs(t, args)
	if event.Outcome != "" {
		_ = e.Store.Audit(ctx, event)
		return failure(t.Service.Protocol, event.Outcome, false)
	}
	event.Outcome = "allowed"
	if e.Store.Audit(ctx, event) != nil {
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	event.Action, event.Outcome = "invoke", "started"
	if options.DryRun {
		event.Action, event.Outcome = "dry-run", "validated"
		if e.Store.Audit(ctx, event) != nil {
			return failure("gateway", "AUDIT_UNAVAILABLE", true)
		}
		return Result{Protocol: "gateway", Data: map[string]any{"valid": true, "revision": snap.Revision}}
	}
	if t.Shape != "unary" {
		return failure(t.Service.Protocol, "STREAM_HANDLE_REQUIRED", false)
	}
	release := e.acquire(ctx, t)
	if release == nil {
		event.Outcome = "quota_exceeded"
		_ = e.Store.Audit(ctx, event)
		return failure("gateway", "QUOTA_EXCEEDED", true)
	}
	defer release()
	if e.Store.Audit(ctx, event) != nil {
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	defer func() {
		elapsed := time.Since(start)
		millis := float64(elapsed.Microseconds()) / 1000
		event.Digest, event.ElapsedMillis = t.Digest, &millis
		event.Outcome = out.Code
		if event.Outcome == "" {
			event.Outcome = "completed"
		}
		auditContext, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		_ = e.Store.Audit(auditContext, event)
		e.metrics.Record(t, out, elapsed)
	}()
	cacheKey := ""
	if isReadOnly(t) && t.Service.CacheTTL > 0 && !options.BypassCache && !hasConditional(args) {
		if epoch, err := e.Store.CacheGeneration(ctx, t.Key()); err == nil {
			cacheKey = hash([]any{tenant, p.Subject, p.Roles, p.Scopes, t.Digest, t.Service, epoch, args})
			e.mu.Lock()
			cached, ok := e.cache[cacheKey]
			e.mu.Unlock()
			if ok && time.Now().Before(cached.expires) {
				return cached.result
			}
		}
	}
	var result Result
	if t.Service.Protocol == "workflow" {
		result = e.executeWorkflow(ctx, p, snap, t, args)
	} else {
		result = e.dispatch(ctx, t, args)
	}
	result = e.inspectResult(t, result)
	if cacheKey != "" && result.Code == "" && (result.Status == 0 || result.Status == 200) &&
		!strings.Contains(strings.ToLower(result.Headers["Cache-Control"]), "no-store") &&
		!strings.Contains(strings.ToLower(result.Headers["Cache-Control"]), "no-cache") &&
		result.Headers["Vary"] != "*" {
		e.mu.Lock()
		if len(e.cache) >= 2048 {
			clear(e.cache)
		}
		e.cache[cacheKey] = cacheEntry{result: result, expires: time.Now().Add(time.Duration(t.Service.CacheTTL) * time.Second)}
		e.mu.Unlock()
	}
	return result
}

func (e *Engine) inspectResult(t Tool, result Result) Result {
	payload, err := json.Marshal(result)
	if err != nil || int64(len(payload)) > t.Service.Policy.MaxBytes {
		return failure(t.Service.Protocol, "RESPONSE_LIMIT", false)
	}
	if matchesDenyText(payload, t.Service.Policy.DeniedText) {
		return failure(t.Service.Protocol, "RESPONSE_BLOCKED", false)
	}
	return result
}

func isReadOnly(t Tool) bool {
	return (t.Service.Protocol == "http" && (t.Method == "GET" || t.Method == "HEAD")) ||
		(t.Service.Protocol == "trpc" && t.Method == "query")
}

func hasConditional(args map[string]any) bool {
	headers, _ := args["header"].(map[string]any)
	for name := range headers {
		if strings.HasPrefix(strings.ToLower(name), "if-") || strings.EqualFold(name, "cache-control") {
			return true
		}
	}
	return false
}

func (e *Engine) acquire(ctx context.Context, t Tool) func() {
	if e.Runtime != nil {
		return e.Runtime.acquire(ctx, t)
	}
	key := t.Key()
	e.mu.Lock()
	window := e.quota[key]
	current := time.Now().Unix() / 60
	if window.minute != current {
		window.minute, window.calls = current, 0
	}
	if window.calls >= t.Service.Policy.RatePerMin || window.active >= t.Service.Policy.MaxInFlight {
		e.mu.Unlock()
		return nil
	}
	window.calls++
	window.active++
	e.quota[key] = window
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		window := e.quota[key]
		window.active--
		e.quota[key] = window
		e.mu.Unlock()
	}
}

func (e *Engine) dispatch(ctx context.Context, t Tool, args map[string]any) Result {
	adapter := e.Adapters[t.Service.Protocol]
	if adapter == nil {
		return failure("gateway", "ADAPTER_UNAVAILABLE", true)
	}
	endpoints := []string{t.Service.Endpoint}
	if isReadOnly(t) {
		alternate := t.Service.Secondary
		if alternate == "" {
			alternate = t.Service.Endpoint
		}
		endpoints = append(endpoints, alternate)
	}
	result := failure(t.Service.Protocol, "CIRCUIT_OPEN", true)
	for _, endpoint := range endpoints {
		if ctx.Err() != nil {
			return failure(t.Service.Protocol, "DEADLINE_EXCEEDED", true)
		}
		key := t.Service.Key() + "/" + endpoint
		if !e.tryCircuit(key) {
			continue
		}
		t.Service.Endpoint = endpoint
		callCtx, end := e.metrics.Start(ctx, "adapter."+t.Service.Protocol)
		start := time.Now()
		result = adapter.Invoke(callCtx, t, args)
		e.metrics.Upstreams.WithLabelValues(t.Service.Tenant, t.Service.ID, t.Service.Protocol).Observe(time.Since(start).Seconds())
		end()
		e.updateCircuit(ctx, key, t, result.Retryable)
		if !result.Retryable {
			return result
		}
	}
	return result
}

func (e *Engine) RunHealth(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := e.Snapshots.Load(time.Now())
			if snapshot == nil {
				continue
			}
			seen := make(map[string]bool)
			for _, t := range snapshot.Tools {
				adapter := e.Adapters[t.Service.Protocol]
				if adapter == nil {
					continue
				}
				for _, endpoint := range []string{t.Service.Endpoint, t.Service.Secondary} {
					key := t.Service.Key() + "/" + endpoint
					if endpoint == "" || seen[key] {
						continue
					}
					seen[key] = true
					e.mu.Lock()
					open := !e.circuits[key].until.IsZero()
					e.mu.Unlock()
					if !open || !e.tryCircuit(key) {
						continue
					}
					probe, cancel := context.WithTimeout(ctx, 2*time.Second)
					service := t.Service
					service.Endpoint = endpoint
					failed := !adapter.CheckHealth(probe, service)
					cancel()
					e.updateCircuit(ctx, key, t, failed)
				}
			}
		}
	}
}

func (e *Engine) tryCircuit(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	c := e.circuits[key]
	if time.Now().Before(c.until) || c.probing {
		return false
	}
	if !c.until.IsZero() {
		c.probing = true
		e.circuits[key] = c
	}
	return true
}

func (e *Engine) updateCircuit(ctx context.Context, key string, t Tool, failed bool) {
	e.mu.Lock()
	c := e.circuits[key]
	transition := ""
	if failed {
		c.failures++
		if c.failures >= 3 {
			if c.until.IsZero() || c.probing {
				transition = "open"
			}
			c.until = time.Now().Add(10 * time.Second)
		}
		c.probing = false
		e.circuits[key] = c
	} else {
		if !c.until.IsZero() {
			transition = "closed"
		}
		delete(e.circuits, key)
	}
	e.mu.Unlock()
	if transition != "" {
		_ = e.Store.Audit(ctx, Event{Tenant: t.Service.Tenant, Object: t.Name, Action: "circuit", Outcome: transition})
	}
}
