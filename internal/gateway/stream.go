package gateway

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const streamTTL = 5 * time.Minute
const streamBuffer = 16
const maxLiveStreams = 4000

type streamingAdapter interface {
	Stream(context.Context, Tool, map[string]any) (NativeStream, error)
}

type Handle struct {
	owner   Identity
	tool    Tool
	expires time.Time
	cancel  context.CancelFunc
	ctx     context.Context
	send    chan streamCommand
	mu      sync.Mutex
	output  []streamRecord
	space   chan struct{}
	next    uint64
	status  string
}

type streamCommand struct {
	args map[string]any
	half bool
}

type streamRecord struct {
	Cursor uint64 `json:"cursor"`
	Value  Result `json:"value"`
}

func (e *Engine) OpenStream(ctx context.Context, p Identity, tenant, name string, args map[string]any) Result {
	snapshot := e.Snapshots.Load(time.Now())
	if snapshot == nil {
		return failure("gateway", "SNAPSHOT_UNAVAILABLE", true)
	}
	t, ok := snapshot.Tools[tenant+"/"+name]
	adapter, hasStream := e.Adapters[t.Service.Protocol].(streamingAdapter)
	if !ok || !e.Visible(ctx, p, t) || !hasStream || t.Shape == "unary" {
		return failure("gateway", "TOOL_UNAVAILABLE", false)
	}
	if t.Shape != "client-stream" && t.Shape != "bidi" {
		if code := e.ValidateArgs(t, args); code != "" {
			return failure(t.Service.Protocol, code, false)
		}
	}
	release := e.acquire(ctx, t)
	if release == nil {
		return failure("gateway", "QUOTA_EXCEEDED", true)
	}
	id := opaqueID()
	event := Event{Tenant: tenant, Subject: hash(p.Subject), Object: t.Name, Action: "stream-open", Outcome: "accepted", Trace: id}
	if err := e.Store.Audit(ctx, event); err != nil {
		release()
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	expires := time.Now().Add(streamTTL)
	if !p.Expires.IsZero() && p.Expires.Before(expires) {
		expires = p.Expires
	}
	workerCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), expires)
	h := &Handle{owner: p, tool: t, expires: expires, cancel: cancel, ctx: workerCtx, send: make(chan streamCommand, streamBuffer),
		space: make(chan struct{}, 1), status: "opening"}
	e.mu.Lock()
	for key, handle := range e.streams {
		if !time.Now().Before(handle.expires) {
			delete(e.streams, key)
		}
	}
	if len(e.streams) >= maxLiveStreams {
		e.mu.Unlock()
		cancel()
		release()
		return failure("gateway", "STREAM_CAPACITY", true)
	}
	e.streams[id] = h
	e.mu.Unlock()
	if e.Runtime != nil {
		if err := e.Runtime.createHandle(ctx, id, h); err != nil {
			e.mu.Lock()
			delete(e.streams, id)
			e.mu.Unlock()
			cancel()
			release()
			return failure("gateway", "RUNTIME_UNAVAILABLE", true)
		}
	}
	go func() {
		defer release()
		defer cancel()
		e.runStream(id, h, adapter, args)
		h.mu.Lock()
		event.Outcome = h.status
		h.mu.Unlock()
		event.Action = "stream-close"
		auditCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if e.Runtime != nil {
			e.Runtime.setStatus(auditCtx, id, event.Outcome)
			e.mu.Lock()
			delete(e.streams, id)
			e.mu.Unlock()
		}
		_ = e.Store.Audit(auditCtx, event)
	}()
	return Result{Protocol: "gateway", Data: map[string]any{"handle": id, "expiresAt": expires, "resource": "mcp-gateway://streams/" + id}}
}

func (e *Engine) runStream(id string, h *Handle, adapter streamingAdapter, args map[string]any) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-h.ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				if e.Runtime != nil {
					key := streamKey(id)
					status, err := e.Runtime.client.HGet(h.ctx, key, "status").Result()
					if err != nil || (status != "open" && status != "opening") {
						if status == "" {
							status = "interrupted"
						}
						h.finish(status)
						h.cancel()
						return
					}
					if err := e.Runtime.client.HSet(h.ctx, key, "heartbeat", time.Now().Unix()).Err(); err != nil {
						h.finish("interrupted")
						h.cancel()
						return
					}
				}
				if !e.streamAuthorized(h.ctx, h.owner, h) {
					h.finish("revoked")
					h.cancel()
					return
				}
			}
		}
	}()
	defer close(done)
	stream, err := adapter.Stream(h.ctx, h.tool, args)
	if err != nil {
		h.finish("upstream_unavailable")
		return
	}
	h.mu.Lock()
	if h.status != "opening" {
		h.mu.Unlock()
		return
	}
	h.status = "open"
	h.mu.Unlock()
	if e.Runtime != nil {
		e.Runtime.setStatus(h.ctx, id, "open")
	}
	if h.tool.Shape == "client-stream" || h.tool.Shape == "bidi" {
		go e.sendStream(id, h, stream)
	}
	for {
		value, err := stream.Recv()
		switch {
		case errors.Is(err, io.EOF):
			h.finish("completed")
			return
		case h.ctx.Err() != nil:
			h.finish("interrupted")
			return
		case err != nil:
			h.finish("upstream_error")
			return
		}
		if !e.streamAuthorized(h.ctx, h.owner, h) {
			h.finish("revoked")
			return
		}
		value = e.inspectResult(h.tool, value)
		if value.Code != "" {
			h.finish(value.Code)
			return
		}
		if e.Runtime != nil {
			if err := e.Runtime.append(h.ctx, id, value); err != nil {
				h.finish("interrupted")
				return
			}
			continue
		}
		for {
			h.mu.Lock()
			if len(h.output) < streamBuffer {
				h.next++
				h.output = append(h.output, streamRecord{Cursor: h.next, Value: value})
				h.mu.Unlock()
				break
			}
			h.mu.Unlock()
			select {
			case <-h.ctx.Done():
				h.finish("interrupted")
				return
			case <-h.space:
			}
		}
	}
}

func (e *Engine) sendStream(id string, h *Handle, stream NativeStream) {
	for h.ctx.Err() == nil {
		var command streamCommand
		if e.Runtime != nil {
			next, err := e.Runtime.next(h.ctx, id)
			if errors.Is(err, redis.Nil) {
				continue
			}
			if err != nil {
				h.finish("interrupted")
				h.cancel()
				return
			}
			command = streamCommand{args: next.Args, half: next.Half}
		} else {
			select {
			case <-h.ctx.Done():
				return
			case command = <-h.send:
			}
		}
		if !e.streamAuthorized(h.ctx, h.owner, h) {
			h.finish("revoked")
			h.cancel()
			return
		}
		if command.half {
			if err := stream.HalfClose(); err != nil {
				h.finish("upstream_error")
				h.cancel()
			}
			return
		}
		if err := stream.Send(command.args); err != nil && !errors.Is(err, io.EOF) {
			h.finish("upstream_error")
			h.cancel()
			return
		}
	}
}

func (h *Handle) finish(status string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.status == "open" || h.status == "opening" {
		h.status = status
	}
}

func (e *Engine) streamAuthorized(ctx context.Context, p Identity, h *Handle) bool {
	snapshot := e.Snapshots.Load(time.Now())
	if snapshot == nil {
		return false
	}
	current, ok := snapshot.Tools[h.tool.Key()]
	return ok && current.Digest == h.tool.Digest && policyAllows(p, h.tool) && e.Visible(ctx, p, current)
}

func (e *Engine) StreamAction(ctx context.Context, p Identity, tenant, id, action string, cursor uint64, args map[string]any) Result {
	if len(id) != 32 {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	if _, err := hex.DecodeString(id); err != nil {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	if e.Runtime != nil {
		return e.sharedAction(ctx, p, tenant, id, action, cursor, args)
	}
	e.mu.Lock()
	h := e.streams[id]
	e.mu.Unlock()
	if h == nil || h.owner.Subject != p.Subject || h.tool.Service.Tenant != tenant || time.Now().After(h.expires) ||
		!e.streamAuthorized(ctx, p, h) {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	if action == "send" {
		if code := e.ValidateArgs(h.tool, args); code != "" {
			return failure(h.tool.Service.Protocol, code, false)
		}
	}
	if err := e.Store.Audit(ctx, Event{Tenant: tenant, Subject: hash(p.Subject), Object: h.tool.Name, Action: "stream-" + action, Outcome: "authorized", Trace: id}); err != nil {
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	switch action {
	case "cancel":
		h.finish("cancelled")
		h.cancel()
		return Result{Protocol: "gateway", Data: map[string]any{"status": "cancelled"}}
	case "read":
		h.mu.Lock()
		defer h.mu.Unlock()
		if cursor > h.next {
			return failure("gateway", "INVALID_CURSOR", false)
		}
		unread := slices.DeleteFunc(h.output, func(r streamRecord) bool { return r.Cursor <= cursor })
		if len(unread) != len(h.output) {
			select {
			case h.space <- struct{}{}:
			default:
			}
		}
		h.output = unread
		return Result{Protocol: "gateway", Data: map[string]any{"records": slices.Clone(unread), "status": h.status, "cursor": h.next}}
	case "send", "close":
		if h.tool.Shape != "client-stream" && h.tool.Shape != "bidi" {
			return failure("gateway", "INVALID_STREAM_ACTION", false)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if (h.status != "opening" && h.status != "open") || h.ctx.Err() != nil {
			return failure("gateway", "STREAM_CLOSED", false)
		}
		select {
		case h.send <- streamCommand{args: args, half: action == "close"}:
			return Result{Protocol: "gateway", Data: map[string]any{"accepted": true}}
		default:
			return failure("gateway", "BACKPRESSURE", true)
		}
	default:
		return failure("gateway", "INVALID_STREAM_ACTION", false)
	}
}
