# SchemaRelay learning plan

This is a guided path through the project. Each stage has a small goal, a few files to read, and a hands-on checkpoint. We pause after each checkpoint so questions can be answered before moving on.

## Stage 1 — What are we building?

SchemaRelay is a governed gateway: it discovers API schemas, turns approved schemas into MCP tools, and safely routes a caller's request to REST, gRPC, or tRPC services. It is the control point between an AI client and many internal APIs.

Read: `README.md`, `docs/architecture.md`.

Checkpoint: explain the path `client -> gateway -> adapter -> upstream` and why an unapproved tool is disabled.

## Stage 2 — Requirements and boundaries

Separate functional requirements (what it must do) from non-functional requirements (how safely, quickly, and reliably it must do it). We will write a one-page requirements map and identify what the local Minikube profile can prove.

Read: `docs/protocols.md`, `docs/operations.md`.

Checkpoint: classify five requirements as functional or non-functional and name one measurable acceptance test for each.

## Stage 3 — One unary request

Trace one `tools/call` from authentication through authorization, schema validation, adapter translation, upstream response normalization, audit, and metrics.

Read: `internal/gateway/mcp.go`, `internal/gateway/engine.go`, `internal/gateway/adapters.go`.

Checkpoint: run the smoke test and draw the request on paper.

## Stage 4 — Control plane and governance

Learn registry, discovery, owner approval, policy, reconciliation, signed snapshots, and emergency revocation. The key idea is that configuration changes are proposed and verified before data-plane use.

Read: `internal/gateway/control.go`, `internal/gateway/discovery.go`, `internal/gateway/store.go`.

Checkpoint: demonstrate disabled discovery, approval, hot activation, compatible drift, and quarantine for breaking drift.

## Stage 5 — Protocol adapters

Compare the versioned Protobuf adapter SPI with the HTTP, gRPC, and TypeScript tRPC implementations.

Read: `api/adapter/v1/adapter.proto`, `internal/gateway/grpc.go`, `adapters/trpc/src/server.ts`.

Checkpoint: add or inspect one fixture and describe how its input and error are normalized.

## Stage 6 — Streaming, jobs, and recovery

Study bounded queues, portable handles, cancellation, durable jobs, cache scope, failover, and worker-loss behavior.

Read: `internal/gateway/stream.go`, `internal/gateway/jobs.go`, `internal/gateway/runtime.go`.

Checkpoint: explain what happens when a worker dies halfway through a stream.

## Stage 7 — Running and operating it

Use Kustomize and Minikube to inspect the local stack, health probes, telemetry, certificates, and failure tests.

Read: `deploy/`, `scripts/minikube-acceptance.sh`, `scripts/test-cluster-stores.sh`.

Checkpoint: run local acceptance and compare measured behavior with the target SLOs.

## Stage 8 — Production qualification

Only after the earlier stages: canaries, rollback, certificate rotation, chaos tests, 10,000 streams, scaling efficiency, and 30-day SLO evidence.

Checkpoint: produce a qualification report that separates measured outcomes from targets.

## How we will work

We will take one stage at a time. At the end of each stage, ask questions freely; I will use the code and a small example to explain it before we advance. The `learning/` directory is intentionally ignored by Git for private notes and experiments.
