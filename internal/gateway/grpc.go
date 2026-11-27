package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

type GRPC struct {
	Targets     map[string]bool
	Credentials credentials.TransportCredentials
	pool        sync.Map
}

func (g *GRPC) connection(target string) (*grpc.ClientConn, error) {
	if !g.Targets[target] || g.Credentials == nil {
		return nil, errors.New("gRPC target unavailable")
	}
	if existing, ok := g.pool.Load(target); ok {
		return existing.(*grpc.ClientConn), nil
	}
	conn, err := grpc.NewClient("dns:///"+target, grpc.WithTransportCredentials(g.Credentials),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxBodyBytes), grpc.MaxCallSendMsgSize(maxBodyBytes)))
	if err != nil {
		return nil, err
	}
	actual, loaded := g.pool.LoadOrStore(target, conn)
	if loaded {
		_ = conn.Close()
	}
	return actual.(*grpc.ClientConn), nil
}

func (g *GRPC) Close() {
	g.pool.Range(func(_, value any) bool {
		_ = value.(*grpc.ClientConn).Close()
		return true
	})
}

func (g *GRPC) Describe(_ context.Context, service Service, raw []byte) ([]Tool, error) {
	files, err := grpcFiles(raw)
	if err != nil {
		return nil, err
	}
	options := &descriptorpb.FileDescriptorSet{}
	_ = proto.Unmarshal(raw, options)
	seen := make(map[string]bool)
	tools := []Tool{}
	for _, fd := range options.File {
		if strings.HasPrefix(fd.GetName(), "google/protobuf/") {
			continue
		}
		file, err := files.FindFileByPath(fd.GetName())
		if err != nil {
			return nil, err
		}
		for i := 0; i < file.Services().Len(); i++ {
			s := file.Services().Get(i)
			for j := 0; j < s.Methods().Len(); j++ {
				m := s.Methods().Get(j)
				name := toolName(service, string(m.FullName()))
				if seen[name] {
					return nil, fmt.Errorf("duplicate gRPC tool %s", name)
				}
				seen[name] = true
				input, err := json.Marshal(protoSchema(m.Input(), map[protoreflect.FullName]bool{}))
				if err != nil {
					return nil, err
				}
				output, _ := json.Marshal(protoSchema(m.Output(), map[protoreflect.FullName]bool{}))
				shape := "unary"
				switch {
				case m.IsStreamingClient() && m.IsStreamingServer():
					shape = "bidi"
				case m.IsStreamingClient():
					shape = "client-stream"
				case m.IsStreamingServer():
					shape = "server-stream"
				}
				t := Tool{Name: name, Operation: string(m.FullName()), Service: service, Input: input,
					Output: output, Path: "/" + string(s.FullName()) + "/" + string(m.Name()), Shape: shape, State: "disabled",
					Descriptor: raw}
				if location := file.SourceLocations().ByDescriptor(m); location.LeadingComments != "" {
					t.Description = strings.TrimSpace(location.LeadingComments)
				}
				t.Digest = operationDigest(t)
				tools = append(tools, t)
			}
		}
	}
	return tools, nil
}

func grpcFiles(raw []byte) (*protoregistry.Files, error) {
	set := new(descriptorpb.FileDescriptorSet)
	if err := proto.Unmarshal(raw, set); err != nil {
		return nil, err
	}
	return protodesc.NewFiles(set)
}

func protoSchema(m protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool) any {
	if seen[m.FullName()] || strings.HasPrefix(string(m.FullName()), "google.protobuf.") {
		return map[string]any{}
	}
	seen[m.FullName()] = true
	defer delete(seen, m.FullName())
	fields := make(map[string]any)
	required := []string{}
	for i := 0; i < m.Fields().Len(); i++ {
		f := m.Fields().Get(i)
		field := protoField(f, seen)
		if f.IsMap() {
			field = map[string]any{"type": "object", "additionalProperties": protoField(f.MapValue(), seen)}
		} else if f.IsList() {
			field = map[string]any{"type": "array", "items": field}
		}
		fields[f.JSONName()] = field
		if f.Cardinality() == protoreflect.Required {
			required = append(required, f.JSONName())
		}
	}
	return objectSchema(fields, required)
}

func protoField(f protoreflect.FieldDescriptor, seen map[protoreflect.FullName]bool) any {
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return protoSchema(f.Message(), seen)
	case protoreflect.BoolKind:
		return map[string]any{"type": "boolean"}
	case protoreflect.StringKind, protoreflect.BytesKind:
		return map[string]any{"type": "string"}
	case protoreflect.EnumKind, protoreflect.Int64Kind, protoreflect.Uint64Kind, protoreflect.Sint64Kind, protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		return map[string]any{"type": []string{"string", "integer"}}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return map[string]any{"type": []string{"string", "number"}}
	default:
		return map[string]any{"type": "integer"}
	}
}

func grpcMethod(t Tool) (protoreflect.MethodDescriptor, error) {
	files, err := grpcFiles(t.Descriptor)
	if err != nil {
		return nil, err
	}
	found, err := files.FindDescriptorByName(protoreflect.FullName(t.Operation))
	if err != nil {
		return nil, err
	}
	method, ok := found.(protoreflect.MethodDescriptor)
	if !ok {
		return nil, errors.New("descriptor does not contain method")
	}
	return method, nil
}

func grpcInput(d protoreflect.MessageDescriptor, args map[string]any) (*dynamicpb.Message, error) {
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	message := dynamicpb.NewMessage(d)
	err = protojson.Unmarshal(raw, message)
	return message, err
}

func grpcResult(response proto.Message) Result {
	body, err := protojson.Marshal(response)
	if err != nil {
		return failure("grpc", "INVALID_UPSTREAM_PROTOBUF", false)
	}
	return Result{Protocol: "grpc", Data: json.RawMessage(body)}
}

func grpcFailure(err error) Result {
	s := status.Convert(err)
	code := s.Code()
	out := failure("grpc", code.String(), code == codes.Unavailable)
	if len(s.Proto().GetDetails()) != 0 {
		out.Details = s.Proto().GetDetails()
	}
	return out
}

func (g *GRPC) CheckHealth(ctx context.Context, s Service) bool {
	conn, err := g.connection(s.Endpoint)
	if err != nil {
		return false
	}
	out, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: s.HealthPath})
	return err == nil && out.GetStatus() == health.HealthCheckResponse_SERVING
}

func (g *GRPC) Invoke(ctx context.Context, t Tool, args map[string]any) Result {
	method, err := grpcMethod(t)
	if err != nil || t.Shape != "unary" {
		return failure("grpc", "INVALID_RPC", false)
	}
	request, err := grpcInput(method.Input(), args)
	if err != nil {
		return failure("grpc", "INVALID_ARGUMENT", false)
	}
	conn, err := g.connection(t.Service.Endpoint)
	if err != nil {
		return failure("grpc", "UPSTREAM_UNAVAILABLE", true)
	}
	response := dynamicpb.NewMessage(method.Output())
	var headers, trailers metadata.MD
	if err := conn.Invoke(ctx, t.Path, request, response, grpc.Header(&headers), grpc.Trailer(&trailers)); err != nil {
		return grpcFailure(err)
	}
	out := grpcResult(response)
	out.Headers = map[string]string{}
	for k, values := range metadata.Join(headers, trailers) {
		if strings.HasPrefix(k, "grpc-") || k == "content-type" || k == "retry-after" {
			out.Headers[k] = strings.Join(values, ",")
		}
	}
	return out
}

type NativeStream interface {
	Send(map[string]any) error
	Recv() (Result, error)
	HalfClose() error
}

type grpcStream struct {
	stream grpc.ClientStream
	method protoreflect.MethodDescriptor
}

func (g *GRPC) Stream(ctx context.Context, t Tool, args map[string]any) (NativeStream, error) {
	m, err := grpcMethod(t)
	if err != nil {
		return nil, err
	}
	conn, err := g.connection(t.Service.Endpoint)
	if err != nil {
		return nil, err
	}
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: m.IsStreamingClient(), ServerStreams: m.IsStreamingServer()}, t.Path)
	if err != nil {
		return nil, err
	}
	out := grpcStream{stream: stream, method: m}
	if !m.IsStreamingClient() {
		if err := out.Send(args); err != nil {
			return nil, err
		}
		if err := out.HalfClose(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s grpcStream) Send(args map[string]any) error {
	in, err := grpcInput(s.method.Input(), args)
	if err != nil {
		return err
	}
	return s.stream.SendMsg(in)
}

func (s grpcStream) Recv() (Result, error) {
	out := dynamicpb.NewMessage(s.method.Output())
	if err := s.stream.RecvMsg(out); err != nil {
		return Result{}, err
	}
	return grpcResult(out), nil
}

func (s grpcStream) HalfClose() error { return s.stream.CloseSend() }
