#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
profile="${GATEWAY_MINIKUBE_PROFILE:-mcp-gateway}"
if [[ "$profile" != "mcp-gateway" ]]; then
  printf 'Use the isolated mcp-gateway profile for this fixture.\n' >&2
  exit 1
fi
kube=(kubectl --context "$profile" --namespace mcp-gateway)
temp_dir="$(mktemp -d)"
chmod 700 "$temp_dir"
forwarders=()
cleanup() {
  for pid in "${forwarders[@]+"${forwarders[@]}"}"; do kill "$pid" 2>/dev/null || true; done
  rm -r -- "$temp_dir"
}
trap cleanup EXIT

if [[ "${GATEWAY_SKIP_IMAGE_BUILD:-0}" != 1 ]]; then
  minikube -p "$profile" image build -t mcp-gateway:local .
  minikube -p "$profile" image build -t mcp-trpc-adapter:local -f adapters/trpc/Dockerfile .
fi

"${kube[@]}" create namespace mcp-gateway --dry-run=client -o yaml | "${kube[@]}" apply -f -
if ! "${kube[@]}" get secret gateway-credentials >/dev/null 2>&1; then
  go build -o "$temp_dir/gateway" ./cmd/gateway
  "$temp_dir/gateway" keygen "$temp_dir/sign.key" "$temp_dir/verify.key"
  export GATEWAY_SMOKE_ADMIN_TOKEN="$(openssl rand -hex 32)"
  export GATEWAY_SMOKE_AGENT_TOKEN="$(openssl rand -hex 32)"
  python3 - "$temp_dir/tokens.json" <<'PY'
import json
import os
import sys

with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump([
        {"token": os.environ["GATEWAY_SMOKE_ADMIN_TOKEN"], "subject": "local-owner",
         "tenants": ["demo"], "roles": ["owner", "runner"],
         "scopes": ["admin:read", "admin:write", "admin:approve", "tools:invoke", "widgets:read"]},
        {"token": os.environ["GATEWAY_SMOKE_AGENT_TOKEN"], "subject": "local-agent",
         "tenants": ["demo"], "roles": ["runner"], "scopes": ["tools:invoke", "widgets:read"]},
    ], f)
PY
  "${kube[@]}" create secret generic gateway-signing --from-file="$temp_dir/sign.key" --dry-run=client -o yaml | "${kube[@]}" apply -f -
  "${kube[@]}" create secret generic gateway-credentials --from-file="$temp_dir/verify.key" --from-file="$temp_dir/tokens.json"
else
  "${kube[@]}" get secret gateway-credentials -o jsonpath='{.data.tokens\.json}' | base64 -d >"$temp_dir/tokens.json"
  export GATEWAY_SMOKE_ADMIN_TOKEN="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[0]["token"])' "$temp_dir/tokens.json")"
  export GATEWAY_SMOKE_AGENT_TOKEN="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[1]["token"])' "$temp_dir/tokens.json")"
fi
if ! "${kube[@]}" get secret gateway-db >/dev/null 2>&1; then
  password="$(openssl rand -hex 24)"
  printf '%s' "$password" >"$temp_dir/db-password"
  printf 'postgres://gateway:%s@postgres:5432/gateway?sslmode=disable' "$password" >"$temp_dir/db-url"
  "${kube[@]}" create secret generic gateway-db --from-file=password="$temp_dir/db-password" --from-file=url="$temp_dir/db-url"
fi
"${kube[@]}" apply --dry-run=server -k deploy/local
"${kube[@]}" apply -k deploy/local
"${kube[@]}" rollout restart deployment/gateway-control deployment/gateway-data
for workload in postgres valkey fixture trpc-adapter otel gateway-control gateway-data; do
  "${kube[@]}" rollout status "deployment/$workload" --timeout=90s
done

"${kube[@]}" port-forward svc/gateway-control 18081:8080 >"$temp_dir/control.log" 2>&1 &
forwarders+=("$!")
"${kube[@]}" port-forward svc/gateway-data 18080:8080 >"$temp_dir/data.log" 2>&1 &
forwarders+=("$!")
python3 scripts/smoke.py
