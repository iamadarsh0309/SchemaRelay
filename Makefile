PROTOC ?= protoc
MMDC ?= docs/node_modules/.bin/mmdc

.PHONY: build test contracts render manifests

build:
	go build -o bin/gateway ./cmd/gateway
	npm --prefix adapters/trpc ci
	npm --prefix adapters/trpc run build

test:
	go test -race ./...
	npm --prefix adapters/trpc test

contracts:
	"$(PROTOC)" --proto_path=. --descriptor_set_out=/dev/null api/adapter/v1/adapter.proto
	node docs/validate-openapi.cjs api/admin.openapi.yaml
	kubectl kustomize deploy/local >/dev/null

render:
	for diagram in docs/diagrams/*.mmd; do "$(MMDC)" -i "$$diagram" -o "$${diagram%.mmd}.svg" || exit 1; done

manifests:
	kubectl kustomize deploy/local
