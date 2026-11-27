FROM golang:1.25.6-alpine AS build
WORKDIR /source
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /mcp-gateway ./cmd/gateway

FROM alpine:3.22.2
RUN apk add --no-cache ca-certificates
COPY --from=build /mcp-gateway /mcp-gateway
USER 65532:65532
ENTRYPOINT ["/mcp-gateway"]
