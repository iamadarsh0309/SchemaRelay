package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const adminToken = "owner-test-credential-0123456789"
const invokeToken = "agent-test-credential-0123456789"
const outsiderToken = "other-test-credential-0123456789"

var testPolicy = Policy{Roles: []string{"runner"}, Scopes: []string{"widgets:read"}, MaxBytes: 4096, RatePerMin: 240, MaxInFlight: 32}
var agent = Identity{Subject: "agent", Tenants: []string{"demo"}, Roles: []string{"runner"}, Scopes: []string{"tools:invoke", "widgets:read"}}

func TestGovernedOnboarding(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	var mode atomic.Int32
	base := Fixture()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api.json" {
			switch mode.Load() {
			case 1:
				text := strings.Replace(fixtureSchema, `{"name":"label","in":"query","schema":{"type":"string"}}`,
					`{"name":"label","in":"query","schema":{"type":"string"}},{"name":"color","in":"query","schema":{"type":"string"}}`, 1)
				_, _ = io.WriteString(w, text)
				return
			case 2:
				_, _ = io.WriteString(w, strings.Replace(fixtureSchema, `"operationId":"get-widget"`, `"operationId":"another-tool"`, 1))
				return
			case 3:
				http.Error(w, "offline", http.StatusServiceUnavailable)
				return
			}
		}
		if strings.HasPrefix(r.URL.Path, "/widgets/") {
			calls.Add(1)
		}
		base.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	// Point the same test at PostgreSQL to exercise the transaction and publication path.
	store, err := OpenStore(ctx, os.Getenv("GATEWAY_TEST_DATABASE_URL"), "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	public, private, _ := ed25519.GenerateKey(nil)
	outbound := Outbound{Client: upstream.Client(), Origins: map[string]bool{upstream.URL: true}}
	adapters := map[string]Adapter{"http": REST{Outbound: outbound}}
	snapshots := NewSnapshots(public, time.Hour)
	controller := NewController(store, snapshots, private, outbound, adapters)
	if err := controller.FenceWorker(ctx); err != nil {
		t.Fatal(err)
	}
	if err := controller.Publish(ctx); err != nil {
		t.Fatal(err)
	}
	engine := NewEngine(store, snapshots, adapters)
	auth := &Auth{}
	owner := Identity{Subject: "owner", Tenants: []string{"demo"}, Roles: []string{"owner", "runner"},
		Scopes: []string{"admin:read", "admin:write", "admin:approve", "tools:invoke", "widgets:read"}}
	if err := auth.SetTokens([]Token{{adminToken, owner}, {invokeToken, agent}, {outsiderToken, Identity{Subject: "outside", Tenants: []string{"other"}, Scopes: []string{"tools:invoke"}}}}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	engine.MountData(mux, TransportOptions{Auth: auth, Tenants: []string{"demo", "other"}, LegacySSE: true})
	Admin{Controller: controller, Engine: engine, Auth: auth}.Mount(mux)
	handler := httptest.NewServer(mux)
	defer handler.Close()

	id := "widgets-" + opaqueID()[:8]
	service := Service{Owner: "owner", Protocol: "http", Source: upstream.URL + "/api.json", Endpoint: upstream.URL, HealthPath: "/health", Version: 1, Policy: testPolicy, CacheTTL: 60, Async: true}
	adminRequest(t, handler.URL, http.MethodPut, "services/"+id, service, http.StatusAccepted)
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := store.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	name := id + "-get-widget-v1"
	reportKey := "demo/" + id + "/v1"
	if state.Tools["demo/"+name].State != "disabled" || !state.Reports[reportKey].HealthReady {
		t.Fatalf("bad discovery: %+v", state)
	}
	clientModern := connectMCP(t, handler.URL+"/tenants/demo/mcp", invokeToken, modern)
	defer clientModern.Close()
	clientPrevious := connectMCP(t, handler.URL+"/tenants/demo/mcp", invokeToken, previous)
	defer clientPrevious.Close()
	checkToolList(t, clientModern, name, false)
	checkToolList(t, clientPrevious, name, false)
	proposal := adminRequest(t, handler.URL, http.MethodPost, "tools/"+name+"/proposals", nil, http.StatusAccepted)
	adminRequest(t, handler.URL, http.MethodPost, "proposals/"+proposal["proposal"].(string)+"/approve", nil, http.StatusAccepted)
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	checkToolList(t, clientModern, name, true)
	checkToolList(t, clientPrevious, name, true)
	args := map[string]any{"path": map[string]any{"id": "first"}}
	out := call(t, clientModern, "gateway-dry-run", map[string]any{"tool": name, "arguments": args})
	if out.Code != "" || calls.Load() != 0 {
		t.Fatalf("dry-run dispatched: %+v", out)
	}
	out = call(t, clientModern, name, args)
	if out.Code != "" || out.Status != 200 || calls.Load() != 1 {
		t.Fatalf("invoke: %+v", out)
	}
	if out = call(t, clientPrevious, name, args); out.Code != "" || calls.Load() != 1 {
		t.Fatalf("cache: %+v", out)
	}
	args["header"] = map[string]any{"If-None-Match": `"v1"`}
	if out = call(t, clientModern, name, args); out.Status != 304 || calls.Load() != 2 {
		t.Fatalf("conditional HTTP: %+v", out)
	}
	if store.pool != nil {
		jobCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		engine.RunJobs(jobCtx)
		job := call(t, clientModern, "gateway-job-start", map[string]any{"tool": name, "arguments": map[string]any{"path": map[string]any{"id": "job"}}})
		if job.Code != "" {
			t.Fatalf("job start: %+v", job)
		}
		id := job.Data.(map[string]any)["handle"]
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			job = call(t, clientModern, "gateway-job-read", map[string]any{"handle": id})
			if job.Code != "" {
				t.Fatalf("job read: %+v", job)
			}
			if job.Data.(map[string]any)["status"] == "completed" {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if job.Data.(map[string]any)["status"] != "completed" {
			t.Fatalf("job never completed: %+v", job)
		}
	}

	legacyClient := mcp.NewClient(&mcp.Implementation{Name: "legacy-fixture", Version: "1"}, nil)
	legacy, err := legacyClient.Connect(ctx, &mcp.SSEClientTransport{Endpoint: handler.URL + "/tenants/demo/sse", HTTPClient: authHTTP(invokeToken)}, &mcp.ClientSessionOptions{ProtocolVersion: "2024-11-05"})
	if err != nil {
		t.Fatal(err)
	}
	checkToolList(t, legacy, name, true)
	legacy.Close()

	outsider := mcp.NewClient(&mcp.Implementation{Name: "outside", Version: "1"}, nil)
	if _, err = outsider.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: handler.URL + "/tenants/demo/mcp", HTTPClient: authHTTP(outsiderToken)}, nil); err == nil {
		t.Fatal("a foreign tenant connected")
	}
	mode.Store(1)
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	state, _ = store.Read(ctx)
	if state.Tools["demo/"+name].State != "enabled" || !slices.Contains(state.Reports[reportKey].Drift, name+":compatible") {
		t.Fatalf("optional addition was not reconciled: state=%s drift=%v", state.Tools["demo/"+name].State, state.Reports[reportKey].Drift)
	}
	mode.Store(3)
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	checkToolList(t, clientModern, name, true)
	mode.Store(2)
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	checkToolList(t, clientModern, name, false)
	if out := call(t, clientModern, name, args); out.Code != "TOOL_UNAVAILABLE" {
		t.Fatalf("quarantine bypass: %+v", out)
	}
	audit, err := store.Events(ctx, "demo", 100)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(audit, func(e Event) bool { return e.Action == "invoke" && e.Outcome == "completed" }) {
		t.Fatal("terminal audit event missing")
	}
}

func checkToolList(t *testing.T, session *mcp.ClientSession, name string, visible bool) {
	t.Helper()
	result, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(result.Tools, func(tool *mcp.Tool) bool { return tool.Name == name }) != visible {
		t.Fatalf("unexpected tool visibility for %s", name)
	}
}

func connectMCP(t *testing.T, endpoint, token, version string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "integration", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: endpoint, HTTPClient: authHTTP(token)}, &mcp.ClientSessionOptions{ProtocolVersion: version})
	if err != nil {
		t.Fatal(err)
	}
	if got := session.InitializeResult(); got != nil && got.ProtocolVersion != version {
		t.Fatalf("wrong version: %+v", got)
	}
	return session
}

type bearerTransport string

func (b bearerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	r := request.Clone(request.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}
func authHTTP(token string) *http.Client { return &http.Client{Transport: bearerTransport(token)} }

func call(t *testing.T, session *mcp.ClientSession, name string, args map[string]any) Result {
	t.Helper()
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var out Result
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func adminRequest(t *testing.T, base, method, path string, body any, status int) map[string]any {
	t.Helper()
	raw, _ := json.Marshal(body)
	request, _ := http.NewRequestWithContext(t.Context(), method, base+"/admin/v1/demo/"+path, bytes.NewReader(raw))
	response, err := authHTTP(adminToken).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	res, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != status {
		t.Fatalf("%s %s: %d %s", method, path, response.StatusCode, res)
	}
	var out map[string]any
	if err := json.Unmarshal(res, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestGRPCBidirectionalHandle(t *testing.T) {
	ctx := t.Context()
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{
		Name: proto.String("echo.proto"), Package: proto.String("demo"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Echo"), Field: []*descriptorpb.FieldDescriptorProto{
			{Name: proto.String("message"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
		}}},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("EchoService"), Method: []*descriptorpb.MethodDescriptorProto{
			{Name: proto.String("Chat"), InputType: proto.String(".demo.Echo"), OutputType: proto.String(".demo.Echo"), ClientStreaming: proto.Bool(true), ServerStreaming: proto.Bool(true)},
		}}},
	}}}
	raw, err := proto.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	files, err := grpcFiles(raw)
	if err != nil {
		t.Fatal(err)
	}
	d, err := files.FindDescriptorByName("demo.Echo")
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{ServiceName: "demo.EchoService", HandlerType: (*interface{})(nil),
		Streams: []grpc.StreamDesc{{StreamName: "Chat", ClientStreams: true, ServerStreams: true, Handler: func(_ any, stream grpc.ServerStream) error {
			for {
				message := dynamicpb.NewMessage(d.(protoreflect.MessageDescriptor))
				if err := stream.RecvMsg(message); err != nil {
					if err == io.EOF {
						return nil
					}
					return err
				}
				if err := stream.SendMsg(message); err != nil {
					return err
				}
			}
		}}},
	}, struct{}{})
	go server.Serve(socket)
	defer server.Stop()
	adapter := &GRPC{Targets: map[string]bool{socket.Addr().String(): true}, Credentials: insecure.NewCredentials()}
	defer adapter.Close()
	service := Service{Tenant: "demo", ID: "echo", Version: 1, Protocol: "grpc", Endpoint: socket.Addr().String(), Policy: testPolicy}
	tools, err := adapter.Describe(ctx, service, raw)
	if err != nil || len(tools) != 1 {
		t.Fatalf("descriptor: %+v %v", tools, err)
	}
	tool := tools[0]
	tool.State = "enabled"
	public, private, _ := ed25519.GenerateKey(nil)
	snapshots := NewSnapshots(public, time.Hour)
	store, _ := OpenStore(ctx, "", "")
	state := NewState()
	state.Tools[tool.Key()] = tool
	envelope, err := Seal(state, private, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err = snapshots.Install(envelope, time.Now()); err != nil {
		t.Fatal(err)
	}
	engine := NewEngine(store, snapshots, map[string]Adapter{"grpc": adapter})
	reader := engine
	if valkey := os.Getenv("GATEWAY_TEST_VALKEY_URL"); valkey != "" {
		runtime, err := OpenRuntime(ctx, valkey)
		if err != nil {
			t.Fatal(err)
		}
		defer runtime.Close()
		engine.Runtime = runtime
		reader = NewEngine(store, snapshots, map[string]Adapter{"grpc": adapter})
		reader.Runtime = runtime
		checkWebhook(t, engine, reader, tool.Name)
	}
	out := engine.OpenStream(ctx, agent, "demo", tool.Name, map[string]any{})
	if out.Code != "" {
		t.Fatalf("open: %+v", out)
	}
	handle := out.Data.(map[string]any)["handle"].(string)
	if out = reader.StreamAction(ctx, agent, "demo", handle, "send", 0, map[string]any{"message": "hello"}); out.Code != "" {
		t.Fatalf("send: %+v", out)
	}
	if out = reader.StreamAction(ctx, agent, "demo", handle, "close", 0, nil); out.Code != "" {
		t.Fatalf("close: %+v", out)
	}
	until := time.Now().Add(3 * time.Second)
	for time.Now().Before(until) {
		out = reader.StreamAction(ctx, agent, "demo", handle, "read", 0, nil)
		if out.Code != "" {
			t.Fatalf("read: %+v", out)
		}
		body := out.Data.(map[string]any)
		records := body["records"].([]streamRecord)
		if body["status"] == "completed" && len(records) == 1 {
			payload, _ := json.Marshal(records[0].Value.Data)
			if string(payload) != `{"message":"hello"}` {
				t.Fatal("message changed during translation")
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("stream did not complete: %+v", out)
}

func checkWebhook(t *testing.T, writer, reader *Engine, tool string) {
	t.Helper()
	var key [32]byte
	for i := range key {
		key[i] = byte(i)
	}
	source := EventSource{Tenant: "demo", Name: "echo-" + opaqueID()[:8], Tool: tool, SecretHex: hex.EncodeToString(key[:])}
	if err := writer.SetEventSources([]EventSource{source}); err != nil {
		t.Fatal(err)
	}
	if err := reader.SetEventSources([]EventSource{source}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	writer.MountEvents(mux)
	body := `{"event":"example"}`
	when := strconv.FormatInt(time.Now().Unix(), 10)
	id := "delivery-1"
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte(when + "." + id + "." + body))
	send := func(signature string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/events/demo/"+source.Name, strings.NewReader(body))
		req.Header.Set("X-Gateway-Timestamp", when)
		req.Header.Set("X-Gateway-Delivery", id)
		req.Header.Set("X-Gateway-Signature", signature)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w
	}
	if response := send(strings.Repeat("0", 64)); response.Code != http.StatusUnauthorized {
		t.Fatal("invalid webhook signature accepted")
	}
	signature := hex.EncodeToString(mac.Sum(nil))
	if response := send(signature); response.Code != http.StatusAccepted {
		t.Fatalf("webhook: %s", response.Body)
	}
	if response := send(signature); response.Code != http.StatusAccepted || !strings.Contains(response.Body.String(), `"duplicate":true`) {
		t.Fatalf("duplicate webhook: %s", response.Body)
	}
	out := reader.ReadEvents(t.Context(), agent, "demo", source.Name, "")
	if out.Code != "" {
		t.Fatalf("event read: %+v", out)
	}
	rows := out.Data.(map[string]any)["records"].([]EventRecord)
	if len(rows) != 1 || string(rows[0].Data) != body {
		t.Fatalf("unexpected webhook delivery: %+v", rows)
	}
}

func TestSnapshotIntegrityAndExpiry(t *testing.T) {
	public, private, _ := ed25519.GenerateKey(nil)
	now := time.Now()
	manager := NewSnapshots(public, time.Minute)
	envelope, _ := Seal(NewState(), private, now)
	if err := manager.Install(envelope, now); err != nil {
		t.Fatal(err)
	}
	envelope.Payload[0] ^= 1
	if err := manager.Install(envelope, now); err == nil {
		t.Fatal("tampered snapshot accepted")
	}
	if manager.Load(now.Add(2*time.Minute)) != nil {
		t.Fatal("expired snapshot was usable")
	}
}

func TestCanaryEvidenceAndStableCohort(t *testing.T) {
	baseline := canaryEvidence{Calls: 1000, Errors: 1, P99Millis: 15}
	for _, sample := range []struct {
		incoming canaryEvidence
		expected string
	}{
		{canaryEvidence{Calls: 999}, "hold"},
		{canaryEvidence{Calls: 1000, Errors: 8, P99Millis: 15}, "rollback"},
		{canaryEvidence{Calls: 1000, Errors: 1, P99Millis: 40}, "rollback"},
		{canaryEvidence{Calls: 1000, Errors: 1, P99Millis: 15}, "promote"},
	} {
		if got := evaluateTrial(baseline, sample.incoming); got != sample.expected {
			t.Fatalf("expected %s, got %s", sample.expected, got)
		}
	}
	service := Service{Tenant: "demo"}
	base := Tool{Service: service, Digest: "stable"}
	candidate := Tool{Service: service, Digest: "candidate"}
	snapshot := Snapshot{Tools: map[string]Tool{"demo/read": base}, Trials: map[string]Trial{"demo/read": {Tool: candidate, Percent: 5}}}
	var canaries int
	for range 1000 {
		p := Identity{Subject: opaqueID()}
		first, _ := snapshot.ToolFor("demo/read", p)
		second, _ := snapshot.ToolFor("demo/read", p)
		if first.Digest != second.Digest {
			t.Fatal("same subject moved between cohorts")
		}
		if first.Digest == "candidate" {
			canaries++
		}
	}
	if canaries == 0 || canaries == 1000 {
		t.Fatal("cohort assignment did not distribute subjects")
	}
}
