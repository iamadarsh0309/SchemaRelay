package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	adapterv1 "gateway.local/mcp/api/adapter/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type RemoteAdapter struct {
	conn   *grpc.ClientConn
	client adapterv1.AdapterServiceClient
}

func NewRemoteAdapter(target string, creds credentials.TransportCredentials) (*RemoteAdapter, error) {
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(
		grpc.MaxCallSendMsgSize(maxSchemaBytes), grpc.MaxCallRecvMsgSize(maxSchemaBytes)))
	if err != nil {
		return nil, err
	}
	return &RemoteAdapter{conn: conn, client: adapterv1.NewAdapterServiceClient(conn)}, nil
}

func (r *RemoteAdapter) Close() error { return r.conn.Close() }

func remoteService(s Service) *adapterv1.Service {
	return &adapterv1.Service{Tenant: s.Tenant, Id: s.ID, Version: uint32(s.Version), Source: s.Source, Endpoint: s.Endpoint, HealthPath: s.HealthPath}
}

func (r *RemoteAdapter) Describe(ctx context.Context, s Service, raw []byte) ([]Tool, error) {
	service := remoteService(s)
	doc, err := r.client.Describe(ctx, &adapterv1.DescribeRequest{Service: service, Schema: raw})
	if err != nil {
		return nil, err
	}
	generated, err := r.client.GenerateTools(ctx, &adapterv1.GenerateToolsRequest{Service: service, CanonicalSchema: doc.GetCanonicalSchema()})
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	tools := make([]Tool, 0, len(generated.GetOperations()))
	for _, op := range generated.GetOperations() {
		t := Tool{Name: toolName(s, op.GetId()), Operation: op.GetId(), Service: s, Description: op.GetDescription(),
			Input: op.GetInputSchema(), Output: op.GetOutputSchema(), Method: op.GetMethod(), Path: op.GetPath(), Shape: op.GetShape(), State: "disabled"}
		if seen[t.Name] || t.Operation == "" {
			return nil, errors.New("invalid or duplicate remote operation")
		}
		if _, err := compileSchema(t.Input); err != nil {
			return nil, err
		}
		t.Digest = operationDigest(t)
		seen[t.Name] = true
		tools = append(tools, t)
	}
	return tools, nil
}

func (r *RemoteAdapter) CheckHealth(ctx context.Context, s Service) bool {
	out, err := r.client.CheckHealth(ctx, &adapterv1.CheckHealthRequest{Service: remoteService(s)})
	return err == nil && out.GetReady()
}

func remoteRequest(ctx context.Context, t Tool, args map[string]any) *adapterv1.InvokeRequest {
	raw, _ := json.Marshal(args)
	out := &adapterv1.InvokeRequest{Service: remoteService(t.Service), Operation: &adapterv1.Operation{
		Id: t.Operation, Description: t.Description, InputSchema: t.Input, OutputSchema: t.Output, Method: t.Method, Path: t.Path, Shape: t.Shape,
	}, ArgumentsJson: raw}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) > 0 {
		out.BudgetMs = uint32(time.Until(deadline).Milliseconds())
	}
	return out
}

func remoteResult(protocol string, res *adapterv1.InvokeResponse, err error) Result {
	if err != nil {
		return failure(protocol, "ADAPTER_UNAVAILABLE", status.Code(err) == codes.Unavailable)
	}
	out := Result{Protocol: protocol, Code: res.GetCode(), Status: int(res.GetStatus()), Headers: res.GetHeaders(), Retryable: res.GetRetryable()}
	if raw := res.GetDataJson(); json.Valid(raw) {
		out.Data = json.RawMessage(raw)
	}
	if raw := res.GetNativeDetailsJson(); json.Valid(raw) {
		out.Details = json.RawMessage(raw)
	}
	return out
}

func (r *RemoteAdapter) Invoke(ctx context.Context, t Tool, args map[string]any) Result {
	out, err := r.client.Invoke(ctx, remoteRequest(ctx, t, args))
	return remoteResult(t.Service.Protocol, out, err)
}

func (r *RemoteAdapter) Stream(ctx context.Context, t Tool, args map[string]any) (NativeStream, error) {
	stream, err := r.client.Stream(ctx)
	if err != nil {
		return nil, err
	}
	err = stream.Send(&adapterv1.StreamRequest{Frame: &adapterv1.StreamRequest_Open{Open: remoteRequest(ctx, t, args)}})
	return remoteStream{stream: stream, protocol: t.Service.Protocol}, err
}

type remoteStream struct {
	stream   adapterv1.AdapterService_StreamClient
	protocol string
}

func (s remoteStream) Send(args map[string]any) error {
	raw, err := json.Marshal(args)
	if err != nil {
		return err
	}
	return s.stream.Send(&adapterv1.StreamRequest{Frame: &adapterv1.StreamRequest_ArgumentsJson{ArgumentsJson: raw}})
}

func (s remoteStream) Recv() (Result, error) {
	out, err := s.stream.Recv()
	if err != nil {
		return Result{}, err
	}
	return remoteResult(s.protocol, out.GetMessage(), nil), nil
}

func (s remoteStream) HalfClose() error { return s.stream.CloseSend() }
