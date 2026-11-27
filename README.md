# MCP Gateway

A Go control plane and MCP data plane with HTTP and gRPC adapters and a separate TypeScript tRPC adapter. The gateway turns approved upstream operations into versioned, tenant-scoped MCP tools. Discovery starts tools disabled. Owner approval activates a signed revision without restarting the data plane.

## Run the reference deployment

Use Go 1.25, Node 24 or later, Docker, Minikube, kubectl, Python 3, and OpenSSL. The acceptance script targets only the isolated `mcp-gateway` context and generates credentials on its first run.

```sh
minikube start -p mcp-gateway --driver=docker --cpus=2 --memory=3500 --keep-context
scripts/minikube-acceptance.sh
scripts/test-cluster-stores.sh
```

The local overlay starts the controller, two data-plane replicas, the tRPC adapter, PostgreSQL, Valkey, an OpenTelemetry collector, and a REST fixture. The smoke test registers the fixture, waits for disabled discovery, approves the tool, then exercises dry-run, invocation, conditional HTTP, and emergency disablement. The store tests use a temporary database and two engine instances sharing Valkey.

Expose the local Admin UI and MCP endpoint on loopback using separate terminals.

```sh
kubectl --context mcp-gateway -n mcp-gateway port-forward svc/gateway-control 18081:8080
kubectl --context mcp-gateway -n mcp-gateway port-forward svc/gateway-data 18080:8080
```

The Admin UI is at `http://127.0.0.1:18081/admin`. The MCP endpoint is `http://127.0.0.1:18080/tenants/demo/mcp`. The deployment stores local test tokens in the `gateway-credentials` Secret. The local overlay uses plaintext within the isolated development stack. Use authenticated TLS and separate workload credentials for a shared deployment.

The optional [Keycloak realm](deploy/identity/gateway-realm.json) configures a demo OAuth client with PKCE. Create the `keycloak-bootstrap` Secret with a `password` key before applying `deploy/identity`. Set the gateway issuer to `http://127.0.0.1:18082/realms/gateway`, JWKS URL to `http://keycloak:8080/realms/gateway/protocol/openid-connect/certs`, and audience to `mcp-gateway` for this local profile. The [cert-manager example](deploy/certificates/certificates.yaml) requires cert-manager CRDs and creates short-lived leaf secrets for mounting into the gateway and adapter. Use an independently operated CA in production.

## Architecture package

- [Component and trust-boundary diagram, execution sequences, and rollout](docs/architecture.md)
- [Protocol compatibility and adapter SPI requirements](docs/protocols.md)
- [Failure modes, SLOs, and acceptance scenarios](docs/operations.md)
- [Admin API contract](api/admin.openapi.yaml) and [Protobuf adapter contract](api/adapter/v1/adapter.proto)
- [Kubernetes overlay](deploy/local/kustomization.yaml) and [configuration examples](fixtures)

## Runtime options

The binary runs in `control`, `data`, `all`, or `stdio` mode. Split planes require `GATEWAY_DATABASE_URL` and explicit matching snapshot verification and signing keys. The `data` mode only needs the verification key. Set `GATEWAY_TENANTS` to the authorized endpoint names and `GATEWAY_ALLOWED_ORIGINS` to explicitly approved schema and HTTP upstream origins. Set `GATEWAY_GRPC_TARGETS` to approved host and port pairs. Set `GATEWAY_TRPC_ADAPTER` to the adapter gRPC address and its own `TRPC_ALLOWED_ORIGINS` separately. Set `GATEWAY_VALKEY_URL` to enable shared quotas and handles across replicas.

Production configuration requires `GATEWAY_TLS_CERT` and `GATEWAY_TLS_KEY` for incoming TLS. Use `GATEWAY_UPSTREAM_CA`, `GATEWAY_UPSTREAM_CERT`, and `GATEWAY_UPSTREAM_KEY` for protected upstream connections. Mount rotated certificate files at the same paths. For remote OAuth configure `GATEWAY_OAUTH_ISSUER`, `GATEWAY_OAUTH_AUDIENCE`, `GATEWAY_OAUTH_JWKS`, and `GATEWAY_PUBLIC_URL`. The gateway expects tenant and role arrays in `tenants` and `roles` and a space-separated `scope` claim. API tokens are read from `GATEWAY_TOKEN_FILE`.

Set `GATEWAY_DESIRED_FILE` to a projected GitOps JSON file with a `services` array. The control plane reconciles the file and returns a proposed desired patch for Admin API changes to Git-owned fields. Set `GATEWAY_DISCOVERY_FILE` to configure additional Kubernetes, Consul, etcd, and IDL or JSON catalog sources. Each inventory is tenant-bound, and its candidate upstreams must pass the gateway's origin allowlist. See the [discovery example](fixtures/discovery.json).

For stdio, configure `GATEWAY_STDIO_TENANT`, `GATEWAY_STDIO_TOKEN`, and the publication and credential settings. Use `gateway stdio` as the client subprocess command. For a single local process use `gateway all` and explicitly set `GATEWAY_ALLOW_INSECURE=1` on loopback.

## Verification

```sh
go test -race ./...
npm --prefix adapters/trpc ci
npm --prefix adapters/trpc test
npm --prefix docs ci
make contracts
make render
```

Contract validation needs `protoc` and `kubectl`. Rendering uses the pinned Mermaid CLI and a Chromium browser. `MMDC` can point to an existing Mermaid CLI installation.

The reference supports secure admission, approved schema discovery, quarantine, signed hot activation, HTTP, gRPC and tRPC translation, portable stream handles, PostgreSQL-backed jobs, and bounded workflow composition. Set `GATEWAY_CANARY=1` to stage compatible unary schema changes through tenant/principal cohorts with automated regression rollback. Remaining production gates include multi-environment promotion, automated tuning, immutable archive delivery, distributed legacy subscription compatibility, MCP Tasks negotiation, webhook subscription delivery, and scale and chaos qualification.
