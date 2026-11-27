package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"gateway.local/mcp/internal/gateway"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestStdioProcess(t *testing.T) {
	if os.Getenv("GATEWAY_STDIO_TEST_CHILD") == "1" {
		os.Args = []string{os.Args[0], "stdio"}
		if err := run(slog.Default()); err != nil {
			slog.Error("stdio test process stopped", "error", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	dir := t.TempDir()
	privatePath, publicPath := filepath.Join(dir, "sign.key"), filepath.Join(dir, "verify.key")
	if err := writeKeys(privatePath, publicPath); err != nil {
		t.Fatal(err)
	}
	private, public, err := loadKeysFromFixture(privatePath, publicPath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := gateway.OpenStore(t.Context(), "", dir)
	if err != nil {
		t.Fatal(err)
	}
	controller := gateway.NewController(store, gateway.NewSnapshots(public, time.Hour), private, gateway.Outbound{}, nil)
	if err := controller.FenceWorker(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := controller.Publish(t.Context()); err != nil {
		t.Fatal(err)
	}
	const token = "stdio-test-fixture-credential-123"
	tokenPath := filepath.Join(dir, "tokens.json")
	payload, _ := json.Marshal([]gateway.Token{{Token: token, Identity: gateway.Identity{
		Subject: "agent", Tenants: []string{"demo"}, Scopes: []string{"tools:invoke"},
	}}})
	if err := os.WriteFile(tokenPath, payload, 0600); err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"2026-07-28", "2025-11-25"} {
		t.Run(version, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStdioProcess$")
			command.Env = append(os.Environ(),
				"GATEWAY_STDIO_TEST_CHILD=1", "GATEWAY_ALLOW_INSECURE=1", "GATEWAY_STATE_DIR="+dir,
				"GATEWAY_TOKEN_FILE="+tokenPath, "GATEWAY_STDIO_TOKEN="+token, "GATEWAY_STDIO_TENANT=demo",
				"GATEWAY_DATABASE_URL=", "GATEWAY_SIGNING_KEY=", "GATEWAY_VERIFY_KEY=", "GATEWAY_VALKEY_URL=",
				"GATEWAY_TRPC_ADAPTER=", "GATEWAY_ALLOWED_ORIGINS=", "GATEWAY_GRPC_TARGETS=")
			command.Stderr = os.Stderr
			client := mcp.NewClient(&mcp.Implementation{Name: "stdio-test", Version: "1"}, nil)
			session, err := client.Connect(ctx, &mcp.CommandTransport{Command: command}, &mcp.ClientSessionOptions{ProtocolVersion: version})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			response, err := session.ListTools(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(response.Tools, func(tool *mcp.Tool) bool { return tool.Name == "gateway-dry-run" }) {
				t.Fatal("stdio client did not receive authorized tools")
			}
		})
	}
}

func loadKeysFromFixture(privatePath, publicPath string) ([]byte, []byte, error) {
	private, err := readKey(privatePath, 64)
	if err != nil {
		return nil, nil, err
	}
	public, err := readKey(publicPath, 32)
	return private, public, err
}
