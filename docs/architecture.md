# MCP Gateway architecture

The control plane owns discovery, desired-state convergence, operator workflows, and signed snapshot publication. The data plane authenticates callers and translates permitted MCP invocations into native service requests. It uses a verified local snapshot for routing and consults a separate revocation path before authorizing calls. Control-plane API availability is independent of an existing data-plane route.

![Gateway components and trust boundaries](diagrams/architecture.svg)

![Tool onboarding and reconciliation](diagrams/reconciliation.svg)

## Request path

![Unary execution](diagrams/unary.svg)

`tools/list`, `tools/call`, and resources apply the same tenant boundary. Token scopes and role/attribute policy are evaluated separately. Scope and role lists are conjunctive across layers. The route's tenant is an input to authorization, never a credential. Tool names encode service, operation, and explicit version. A tool's schema, route, and policy are read from the same snapshot.

The normalized successful result includes `protocol`, `data`, and eligible native status and metadata. Execution failures use `isError` and a stable `code` with optional native details and retry information. Invalid requests and unsupported MCP methods use the protocol's JSON-RPC errors. Gateway failures and protocol-native errors carry distinct codes. Client credentials stay on the client authentication hop. Upstream identity comes from the gateway's workload credentials or a configured service credential.

![Bidirectional streaming with portable handles](diagrams/streaming.svg)

For server-streaming and subscriptions, `open` validates the initial message. For bidirectional and client-streaming, `send` validates each message, `close` half-closes input, and `cancel` terminates the upstream context. `read` returns a page and a cursor the client can acknowledge. Every handle access checks tenant, principal, expiry, and current policy. Only inspected complete messages reach the client. Once a record is delivered it cannot be recalled. A later violation terminates the stream and leaves the client with a partial result and terminal status.

Connection state remains on the worker holding the upstream socket. With Valkey configured, the gateway shares handle ownership, commands and cursor state across replicas in bounded queues with TTL. An expired worker heartbeat yields an `interrupted` outcome. An upstream stream may be reopened according to its replay semantics.

## Control and rollout

The registry's identities are tenant, service, version, and tool name. A candidate service points to an approved schema origin and upstream target. Discovery compiles contracts and creates disabled routes by default. Reports describe missing ownership, policies, descriptions, source availability and health readiness. Approval binds to the current schema digest. The owner can delegate approval through operator RBAC. High-risk tools require separate subjects. Emergency disables are durable across controller reconciliation.

The implementation accepts Kubernetes-mounted desired JSON from a GitOps controller. This file owns managed service and policy fields. The Admin API generates a patch for those fields. The registry keeps owner decisions and emergency overrides. An unavailable source yields an observation and retains the last verified tool. The compatibility analysis accepts unchanged contracts and narrowly proven optional additions to closed input objects. It quarantines output, protocol binding, and ambiguous changes. A rollback may put prior routing configuration back into use only while that schema remains permitted by the live compatibility fence.

Kubernetes Lease election coordinates workers. Every winning worker acquires a new PostgreSQL fencing token, and reconciliation mutations verify that token in the registry transaction. Snapshots are immutable Ed25519-signed documents. Data-plane readers verify integrity, bindings, revision monotonicity, and age before replacing the active snapshot. They continue using the last verified snapshot for up to 24 hours during a publication outage while required runtime dependencies remain available.

Production promotion validates one immutable artifact in dev, staging, and production. With `GATEWAY_CANARY=1`, the controller stages compatible unary schema changes at 5% and 25%. A stable hash of tenant and principal selects the cohort. After a 15-minute window with 1,000 outcomes per cohort, a rise above 0.5 percentage points in error rate or 10 ms in p99 execution latency rolls back the candidate. Insufficient evidence holds the current stage. Emergency denies stay in effect across all revisions. Multi-environment promotion and gating on upstream-excluded overhead and saturation remain production work.

## Deployment and trust model

The local Minikube overlay uses reference fixtures and development credentials. The production boundary requires TLS at each hop, a distinct workload identity per component, an approved upstream origin list plus network egress policy, remote TLS verification, and policy validation before upstream execution. Use regional persistence for audit, snapshots, telemetry, and any stream contents. Keep audit transport credentials separate from query credentials. Archive immutable audit batches with retention enforced in write-once storage and use independent audit delivery monitoring and replay. The local evidence path supports append-only application writes. Production storage must enforce immutability.

The admin entry points and readiness probes are in the [Admin OpenAPI contract](../api/admin.openapi.yaml) and [deployment manifests](../deploy/local/kustomization.yaml). See the [protocol matrix and SPI](protocols.md) and [operational acceptance specification](operations.md) for wire and rollout gates.
