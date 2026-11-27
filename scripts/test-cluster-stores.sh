#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
kube=(kubectl --context mcp-gateway --namespace mcp-gateway)
db="gateway_acceptance_$(date +%s)_$$"
temp_dir="$(mktemp -d)"
chmod 700 "$temp_dir"
pg_pid=""
kv_pid=""
cleanup() {
  if [[ -n "$pg_pid" ]]; then kill "$pg_pid" 2>/dev/null || true; wait "$pg_pid" 2>/dev/null || true; fi
  if [[ -n "$kv_pid" ]]; then kill "$kv_pid" 2>/dev/null || true; wait "$kv_pid" 2>/dev/null || true; fi
  "${kube[@]}" exec deployment/postgres -- dropdb --if-exists -U gateway "$db" >/dev/null 2>&1 || true
  rm -r -- "$temp_dir"
}
trap cleanup EXIT
"${kube[@]}" exec deployment/postgres -- createdb -U gateway "$db"
export GATEWAY_TEST_DATABASE_URL="$("${kube[@]}" get secret gateway-db -o jsonpath='{.data.password}' | base64 -d |
  python3 -c 'import sys,urllib.parse; print("postgres://gateway:"+urllib.parse.quote(sys.stdin.read().strip())+"@127.0.0.1:15432/"+sys.argv[1]+"?sslmode=disable")' "$db")"
export GATEWAY_TEST_VALKEY_URL=redis://127.0.0.1:16379/0
"${kube[@]}" port-forward svc/postgres 15432:5432 >"$temp_dir/pg.log" 2>&1 &
pg_pid="$!"
"${kube[@]}" port-forward svc/valkey 16379:6379 >"$temp_dir/kv.log" 2>&1 &
kv_pid="$!"
for _ in $(seq 1 20); do
  if rg -q 'Forwarding from 127[.]0[.]0[.]1' "$temp_dir/pg.log" && rg -q 'Forwarding from 127[.]0[.]0[.]1' "$temp_dir/kv.log"; then
    go test -race -count=1 -timeout 45s ./...
    exit 0
  fi
  sleep 1
done
printf 'PostgreSQL or Valkey port forward unavailable.\n' >&2
exit 1
