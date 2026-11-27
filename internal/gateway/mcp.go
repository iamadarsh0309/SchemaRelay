package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const modern = "2026-07-28"
const previous = "2025-11-25"

func (e *Engine) MCPServer(tenant string, fallback Identity, legacySSE bool) *mcp.Server {
	versions := []string{modern, previous}
	if legacySSE {
		versions = []string{"2024-11-05"}
	}
	s := mcp.NewServer(&mcp.Implementation{Name: "mcp-gateway", Version: "0.1.0"}, &mcp.ServerOptions{
		SupportedProtocolVersions: versions,
		Capabilities:              &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
	})
	principal := func(ctx context.Context) Identity {
		id := identity(ctx)
		if id.Subject == "" {
			return fallback
		}
		return id
	}
	s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
			p := principal(ctx)
			switch r := request.(type) {
			case *mcp.ListToolsRequest:
				cursor := ""
				if r.Params != nil {
					cursor = r.Params.Cursor
				}
				return e.listTools(ctx, p, tenant, cursor)
			case *mcp.CallToolRequest:
				if r.Params == nil {
					return nil, &jsonrpc.Error{Code: -32602, Message: "Missing call parameters"}
				}
				args, err := decodeArgs(r.Params.Arguments)
				if err != nil {
					return nil, &jsonrpc.Error{Code: -32602, Message: "Tool arguments must be an object"}
				}
				out := e.callMCP(ctx, p, tenant, r.Params.Name, args, r.Params.Meta)
				raw, err := json.Marshal(out)
				if err != nil {
					return nil, err
				}
				res := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}}, IsError: out.Code != ""}
				if !legacySSE {
					res.StructuredContent = out
				}
				return res, nil
			default:
				return next(ctx, method, request)
			}
		}
	})
	s.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: "mcp-gateway://streams/{id}", Name: "stream status", MIMEType: "application/json"}, func(ctx context.Context, r *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		id, ok := strings.CutPrefix(r.Params.URI, "mcp-gateway://streams/")
		if !ok {
			return nil, mcp.ResourceNotFoundError(r.Params.URI)
		}
		out := e.StreamAction(ctx, principal(ctx), tenant, id, "read", 0, nil)
		if out.Code != "" {
			return nil, mcp.ResourceNotFoundError(r.Params.URI)
		}
		text, _ := json.Marshal(out.Data)
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: r.Params.URI, MIMEType: "application/json", Text: string(text)}}}, nil
	})
	if e.Store.pool != nil {
		s.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: "mcp-gateway://jobs/{id}", Name: "job status", MIMEType: "application/json"}, func(ctx context.Context, r *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			id, ok := strings.CutPrefix(r.Params.URI, "mcp-gateway://jobs/")
			if !ok {
				return nil, mcp.ResourceNotFoundError(r.Params.URI)
			}
			out := e.JobAction(ctx, principal(ctx), tenant, id, false)
			if out.Code != "" {
				return nil, mcp.ResourceNotFoundError(r.Params.URI)
			}
			text, _ := json.Marshal(out.Data)
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: r.Params.URI, MIMEType: "application/json", Text: string(text)}}}, nil
		})
	}
	if len(e.EventSources) > 0 {
		s.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: "mcp-gateway://events/{source}", Name: "verified webhook events", MIMEType: "application/json"}, func(ctx context.Context, r *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			name, ok := strings.CutPrefix(r.Params.URI, "mcp-gateway://events/")
			if !ok {
				return nil, mcp.ResourceNotFoundError(r.Params.URI)
			}
			out := e.ReadEvents(ctx, principal(ctx), tenant, name, "")
			if out.Code != "" {
				return nil, mcp.ResourceNotFoundError(r.Params.URI)
			}
			text, _ := json.Marshal(out.Data)
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: r.Params.URI, MIMEType: "application/json", Text: string(text)}}}, nil
		})
	}
	return s
}

func decodeArgs(raw json.RawMessage) (map[string]any, error) {
	args := map[string]any{}
	if len(raw) == 0 {
		return args, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	err := decoder.Decode(&args)
	if args == nil && err == nil {
		err = errors.New("expected object")
	}
	return args, err
}

func (e *Engine) listTools(ctx context.Context, p Identity, tenant, cursor string) (*mcp.ListToolsResult, error) {
	res := &mcp.ListToolsResult{Tools: []*mcp.Tool{}}
	if !p.CanEnter(tenant) || !p.HasScope("tools:invoke") {
		return res, nil
	}
	snap := e.Snapshots.Load(time.Now())
	if snap == nil {
		return nil, &jsonrpc.Error{Code: -32000, Message: "Gateway configuration unavailable"}
	}
	tools := []*mcp.Tool{
		gatewayTool("gateway-batch", "Invoke up to 16 unary tools with independent results.", "items", "array"),
		gatewayTool("gateway-dry-run", "Validate tool input and policy without dispatching.", "tool", "string", "arguments", "object"),
	}
	for _, t := range sortedTools(snap.Tools) {
		t, _ = snap.ToolFor(t.Key(), p)
		if t.Service.Tenant != tenant || !e.Visible(ctx, p, t) {
			continue
		}
		metadata := mcp.Meta{"gateway/version": t.Service.Version, "gateway/shape": t.Shape, "gateway/digest": t.Digest}
		if t.Deprecated != "" {
			metadata["gateway/deprecation"] = t.Deprecated
			metadata["gateway/sunsetAt"] = t.Sunset
		}
		name := t.Name
		schema := t.Input
		if t.Shape != "unary" {
			name += ".open"
			if t.Shape == "bidi" || t.Shape == "client-stream" {
				schema = json.RawMessage(`{"type":"object","additionalProperties":false}`)
			}
		}
		tools = append(tools, &mcp.Tool{Name: name, Description: t.Description, InputSchema: schema, Meta: metadata,
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: isReadOnly(t) && t.Shape == "unary"}})
	}
	tools = append(tools,
		gatewayTool("gateway-stream-send", "Queue a message for a client or bidirectional stream.", "handle", "string", "arguments", "object"),
		gatewayTool("gateway-stream-read", "Read a page and acknowledge an optional previous cursor.", "handle", "string", "cursor", "integer"),
		gatewayTool("gateway-stream-close", "Half-close an upstream stream.", "handle", "string"),
		gatewayTool("gateway-stream-cancel", "Cancel an upstream stream.", "handle", "string"))
	if e.Store.pool != nil {
		tools = append(tools,
			gatewayTool("gateway-job-start", "Start an async-enabled tool and return a job handle.", "tool", "string", "arguments", "object"),
			gatewayTool("gateway-job-read", "Read job status or result.", "handle", "string"),
			gatewayTool("gateway-job-cancel", "Cancel a queued or running job.", "handle", "string"))
	}
	if len(e.EventSources) > 0 {
		tools = append(tools, gatewayTool("gateway-event-read", "Read a cursor page from an authorized event source.", "source", "string", "after", "string"))
	}
	slices.SortFunc(tools, func(a, b *mcp.Tool) int { return strings.Compare(a.Name, b.Name) })
	fingerprint := hash([]any{tenant, p.Subject, p.Roles, p.Scopes, tools})[:24]
	start := 0
	if cursor != "" {
		digest, rawIndex, _ := strings.Cut(cursor, ":")
		offset, err := strconv.Atoi(rawIndex)
		if digest != fingerprint || err != nil || offset < 0 || offset > len(tools) {
			return nil, &jsonrpc.Error{Code: -32602, Message: "Invalid or expired cursor"}
		}
		start = offset
	}
	end := min(start+100, len(tools))
	res.Tools = tools[start:end]
	if end < len(tools) {
		res.NextCursor = fmt.Sprintf("%s:%d", fingerprint, end)
	}
	return res, nil
}

func gatewayTool(name, description string, fields ...string) *mcp.Tool {
	props := make(map[string]any)
	for i := 0; i < len(fields); i += 2 {
		props[fields[i]] = map[string]string{"type": fields[i+1]}
	}
	return &mcp.Tool{Name: name, Description: description, InputSchema: objectSchema(props, []string{fields[0]})}
}

func (e *Engine) callMCP(ctx context.Context, p Identity, tenant, name string, args map[string]any, meta mcp.Meta) Result {
	switch name {
	case "gateway-event-read":
		source, _ := args["source"].(string)
		after, _ := args["after"].(string)
		return e.ReadEvents(ctx, p, tenant, source, after)
	case "gateway-job-start":
		tool, _ := args["tool"].(string)
		input, _ := args["arguments"].(map[string]any)
		if input == nil {
			input = map[string]any{}
		}
		return e.StartJob(ctx, p, tenant, tool, input)
	case "gateway-job-read", "gateway-job-cancel":
		id, _ := args["handle"].(string)
		return e.JobAction(ctx, p, tenant, id, name == "gateway-job-cancel")
	case "gateway-dry-run":
		tool, _ := args["tool"].(string)
		arg, _ := args["arguments"].(map[string]any)
		return e.Call(ctx, p, tenant, tool, arg, CallOptions{DryRun: true})
	case "gateway-batch":
		items, ok := args["items"].([]any)
		if !ok || len(items) == 0 || len(items) > 16 || !p.CanEnter(tenant) || !p.HasScope("tools:invoke") {
			return failure("gateway", "INVALID_BATCH", false)
		}
		out := make([]Result, 0, len(items))
		for _, v := range items {
			item, _ := v.(map[string]any)
			tool, _ := item["tool"].(string)
			arg, _ := item["arguments"].(map[string]any)
			if tool == "" || (item["arguments"] != nil && arg == nil) {
				out = append(out, failure("gateway", "INVALID_ARGUMENT", false))
				continue
			}
			out = append(out, e.Call(ctx, p, tenant, tool, arg, CallOptions{}))
		}
		return Result{Protocol: "gateway", Data: out}
	case "gateway-stream-send", "gateway-stream-read", "gateway-stream-close", "gateway-stream-cancel":
		handle, _ := args["handle"].(string)
		message, _ := args["arguments"].(map[string]any)
		cursor := uint64(0)
		if supplied, ok := args["cursor"].(json.Number); ok {
			var err error
			cursor, err = strconv.ParseUint(supplied.String(), 10, 64)
			if err != nil {
				return failure("gateway", "INVALID_CURSOR", false)
			}
		}
		return e.StreamAction(ctx, p, tenant, handle, strings.TrimPrefix(name, "gateway-stream-"), cursor, message)
	default:
		if tool, ok := strings.CutSuffix(name, ".open"); ok {
			return e.OpenStream(ctx, p, tenant, tool, args)
		}
		bypass, _ := meta["gateway/bypassCache"].(bool)
		dry, _ := meta["gateway/dryRun"].(bool)
		timeoutMillis, _ := meta["gateway/timeoutMs"].(float64)
		return e.Call(ctx, p, tenant, name, args, CallOptions{BypassCache: bypass, DryRun: dry, Timeout: time.Duration(timeoutMillis) * time.Millisecond})
	}
}

type TransportOptions struct {
	Auth          *Auth
	PublicBaseURL string
	Tenants       []string
	LegacySSE     bool
}

func (e *Engine) MountData(mux *http.ServeMux, o TransportOptions) {
	for _, tenant := range o.Tenants {
		base := "/tenants/" + tenant
		endpoint := base + "/mcp"
		server := e.MCPServer(tenant, Identity{}, false)
		handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
			Stateless: true, PropagateRequestCancellation: true, MaxRequestBodyBytes: maxBodyBytes,
		})
		protected := func(transport http.Handler) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				p, err := o.Auth.Authenticate(r.Context(), bearer(r))
				if err != nil {
					w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata="%s/.well-known/oauth-protected-resource%s"`, o.PublicBaseURL, endpoint))
					http.Error(w, "Unauthorized", http.StatusUnauthorized)
					return
				}
				if !p.CanEnter(tenant) {
					http.Error(w, "Forbidden", http.StatusForbidden)
					return
				}
				w.Header().Set("Cache-Control", "private, no-store")
				ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
				transport.ServeHTTP(w, r.WithContext(withIdentity(ctx, p)))
			}
		}
		mux.Handle(endpoint, http.NewCrossOriginProtection().Handler(protected(handler)))
		mux.HandleFunc("GET /.well-known/oauth-protected-resource"+endpoint, func(w http.ResponseWriter, r *http.Request) {
			if o.Auth.Issuer == "" {
				http.NotFound(w, r)
				return
			}
			writeResponse(w, http.StatusOK, map[string]any{"resource": o.PublicBaseURL + endpoint, "authorization_servers": []string{o.Auth.Issuer}, "scopes_supported": []string{"tools:invoke"}})
		})
		if o.LegacySSE {
			legacy := e.MCPServer(tenant, Identity{}, true)
			sse := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return legacy }, nil)
			mux.Handle(base+"/sse", http.NewCrossOriginProtection().Handler(protected(sse)))
		}
	}
	mux.Handle("GET /metrics", e.metrics.Handler())
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, _ *http.Request) {
		if e.Snapshots.Load(time.Now()) == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
