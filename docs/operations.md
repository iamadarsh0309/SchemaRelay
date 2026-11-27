# Operations and acceptance

## Failure modes

| Failure | Detection | Required response and evidence |
| --- | --- | --- |
| Source unreachable | Fetch timeout or unsuccessful status | Keep the last verified contract, record source health, resume reconciliation after a successful fetch. |
| Removed or breaking operation | Route or schema comparison | Quarantine affected tools immediately, record a diff, alert owners, and bind any new approval to the replacement digest. |
| Old controller writes after lease loss | PostgreSQL fencing mismatch | Reject the write, leave the newer registry state intact, and retry under the active lease holder. |
| Control-plane process or network partition | Publication and reconcile age | Continue on a valid verified snapshot with working operational revocation and audit before dispatch. Alert ahead of the snapshot age limit. |
| Audit append unavailable | Append failure | Deny new effects. Reconcile invocations with a start record and unknown terminal state. |
| Upstream pod loss or high latency | Active probe and passive failure burst | Apply bounded deadlines, open the circuit, and fail over eligible operations. Half-open and fail back following a successful probe. |
| Killed stream worker | Expired worker heartbeat in shared state | Set handle outcome to interrupted, preserve approved unread records until TTL, and require a new open. |
| Slow client | Bounded message queue fills | Stop reading from upstream until space is available. Terminate on idle deadline and keep existing approved pages until TTL. |
| Certificate expiry | TLS failure and expiry metric | Reject failed handshakes. Rotate before expiry and recover on renewed certificates. |
| Data store outage | Revocation, handle, quota or audit read fails | Fail closed where correctness depends on shared state. Local caches are an optimization and cannot override revocations. |
| Canary regression | Relative errors, overhead, or saturation | Freeze promotion, atomically select the last permitted revision, retain emergency denies, and audit the rollback. |

The metric labels contain tenant, configured tool or service identity, and protocol. Trace names contain no tool arguments or result payloads. If audit retention requires stronger controls, separate writer, reader, archive, and deletion identities. Record unsigned or unverifiable snapshots as deployment errors.

## Service-level objectives

| SLI | Calculation and gate |
| --- | --- |
| Unary overhead | Measure total time attributable to the gateway with monotonic disjoint spans. Include admission, serialization, adapter hops, inspection, and audit. Exclude the instrumented upstream service execution interval. Require p50 under 20 ms and p99 under 50 ms. Report warm and cold distributions separately. |
| Data-plane availability | Over a rolling 30 days, divide eligible successful calls by all valid, authorized calls to already-registered tools within policy quotas. Count internal timeouts, routing errors, failed dependency checks, and gateway overload. Target 99.99% and record upstream availability as a separate attribution dimension. |
| Control-plane availability | Over a rolling 30 days, divide successful eligible Admin API requests and synthetic reconciliation checks by attempts. Target 99.9%. |
| Streaming capacity | Hold at least 10,000 live upstream streams for 30 minutes with 1 KiB messages at one message per second per stream. Report open latency, delivery latency, dropped streams, queue memory, connection and file descriptor usage. On identical replicas require at least 90% scaling efficiency comparing sustainable throughput at one, two, and four replicas. |
| Onboarding | An eligible source produces disabled tools and a report within one configured reconciliation interval. Approval produces a new tool listing without a data-plane restart. |

## Reproducible checks

Run `make test` for network-local protocol and reconciliation tests. Run `make contracts` with a Mermaid CLI, a Protobuf compiler, and an OpenAPI validator to reproduce the contract checks. Run `scripts/minikube-acceptance.sh` for the cluster smoke test. It deploys the local overlay, verifies onboarding and invocation against the fixture, and uses the configured Minikube profile.

Production gates cover cancellation on every transport, live revocation under load, worker handle interruption, shared-state loss, fault injection during term changes, canary promotion and rollback, audit archive retention, isolated regional deployments, and an offline image install. Record versions, workload, topology, and raw test output alongside calculated SLIs. A Minikube smoke test checks deployment and behavior. Production availability and capacity require controlled load tests and production monitoring.

| Verification entry point | Scenarios exercised |
| --- | --- |
| `go test -race ./...` | Both MCP versions over HTTP and stdio, opt-in legacy SSE, tenant isolation, dry-run, conditional HTTP, drift and quarantine, snapshot signatures, stable canary cohorts, and a bidirectional gRPC stream |
| `npm --prefix adapters/trpc test` | Protobuf discovery and schema validation, tRPC query and mutation, native HTTP batching, and upstream SSE and WebSocket subscriptions |
| `scripts/test-cluster-stores.sh` | Registry and audit against PostgreSQL, durable job execution, cross-engine Valkey stream handles, and verified webhook delivery and deduplication |
| `scripts/minikube-acceptance.sh` | Server-side Kubernetes manifest validation, separate plane rollouts, governance, signed hot publication, and immediate revocation |
