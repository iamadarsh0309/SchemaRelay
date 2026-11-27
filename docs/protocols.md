# Protocol contracts

## MCP transports

| Session behavior | 2026-07-28 | 2025-11-25 | Legacy HTTP+SSE |
| --- | --- | --- | --- |
| Discovery | Per-request metadata and `server/discover` | `initialize` handshake | `initialize` on isolated route |
| Supported entry points | Streamable HTTP and stdio | Streamable HTTP and stdio | Compatibility route, opt-in |
| HTTP cancellation | Close the request stream | `notifications/cancelled` when a session is available | Session notification |
| Long-lived changes | `subscriptions/listen` | Resource subscription plus optional GET SSE | Legacy SSE notifications |
| Bulk dispatch | Governed `gateway-batch` tool | Governed `gateway-batch` tool | Governed `gateway-batch` tool |
| Long-running calls | Job resource and negotiated Tasks extension | Job resource and polling | Job handle with structured information encoded as text |

The table specifies the target contract. The reference HTTP handler uses stateless compatibility for `2025-11-25` and exposes polling for streams and durable PostgreSQL jobs. Distributed compatibility sessions, change notifications, and native MCP Tasks negotiation remain implementation gates. Modern HTTP mirrors and validates MCP headers. Stdio emits protocol messages on stdout and process logs on stderr. Both target MCP revisions use individual JSON-RPC messages.

## Upstream mappings

| Upstream | Source | Result mapping | Streaming |
| --- | --- | --- | --- |
| REST | OpenAPI 3 document with in-document references | Method, path, query, headers, content type, HTTP status and validators | Finite HTTP body in the reference implementation |
| gRPC | Protobuf `FileDescriptorSet` with dependencies | ProtoJSON, gRPC status, eligible metadata and serialized status details | Unary, server-streaming, client-streaming, bidirectional |
| tRPC | Versioned procedure manifest with JSON Schema | Query and mutation results, typed tRPC statuses, per-item native batch results | SSE or WebSocket subscriptions |

Use an explicit manifest for tRPC. Export representable Zod constraints as JSON Schema and list refinements or transforms that remain enforced in the upstream procedure. Pin the transformer for a deployment. For gRPC, compose the effective context deadline from the request budget and configured ceilings. The descriptor compiler rejects unknown operations, and ProtoJSON validates incoming message semantics. A registered HTTP operation may expose conditional headers such as `If-None-Match` and `If-Match`. The adapter forwards 304 and 412 as distinct outcomes.

Use an HTTP tRPC endpoint for queries, mutations, and SSE subscriptions. Register a subscription-only manifest with a WebSocket endpoint for WebSocket subscriptions. Approve the equivalent HTTPS origin in the Go gateway and the WSS origin in the TypeScript adapter.

## Verified webhook resources

Set `GATEWAY_WEBHOOK_FILE` to a secret-mounted JSON array of sources with `tenant`, `name`, `tool`, and `secretHex`. Use a distinct random key of at least 32 bytes per source. The configured tool must be enabled. Its policy governs event size, content, quotas and read permissions.

Post JSON to `/events/{tenant}/{source}` using `X-Gateway-Timestamp` as Unix seconds and `X-Gateway-Delivery` as a unique lowercase identifier. Send `X-Gateway-Signature` as a hex HMAC-SHA256 of the exact bytes `timestamp.delivery.body`. The gateway validates expiry, admission and signature, deduplicates deliveries, and retains up to 64 events for ten minutes after the last delivery. Authorized clients read `mcp-gateway://events/{source}` or page using `gateway-event-read`. Live notifications remain a compatibility gate.

## Adapter SPI

The [versioned Protobuf service](../api/adapter/v1/adapter.proto) is the remote contract. Generated Go bindings accompany it. TypeScript adapters load the same contract using `@grpc/proto-loader`. The built-in adapters use the corresponding Go execution interfaces in-process.

- `Capabilities` advertises protocol names, SPI version, streaming shapes, and native batch support. `Discover` returns service candidates from a configured registry.
- `Describe` identifies an upstream schema and returns canonical bytes with diagnostics. `GenerateTools` returns operations with input/output schemas, bindings, and call shapes. The controller owns naming, approval, and policy.
- `Invoke` gets one already-authorized call. `InvokeBatch` preserves item order and returns a result per item. Coalesce only calls with compatible endpoint, credentials, ordering and policy. Mutations require an explicitly registered bulk contract.
- `Stream` starts with an `open` frame. Each direction observes flow control. An adapter may accept client frames, half-close, or cancel according to its advertised shape. Output sequence numbers are monotonic within a stream. A cancellation terminates native work. `CheckHealth` returns readiness independently of tool execution.
- Messages are bounded. Structured payloads are UTF-8 JSON in the declared bytes fields. Status and retryability have explicit fields. Expose native details only after content inspection and authorization. Use new field numbers for compatible evolution, reserve retired tags, and increment the wire version for breaking changes.

Primary references include the [MCP transport spec](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http), [MCP Tasks extension](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks), [OpenAPI specification](https://spec.openapis.org/oas/), [gRPC deadlines](https://grpc.io/docs/guides/deadlines/), and [tRPC subscriptions](https://trpc.io/docs/server/subscriptions).
