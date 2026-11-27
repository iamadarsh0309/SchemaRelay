package main

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"gateway.local/mcp/internal/gateway"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mode := "all"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	if mode == "keygen" {
		if len(os.Args) != 4 {
			return errors.New("usage: gateway keygen PRIVATE_KEY PUBLIC_KEY")
		}
		return writeKeys(os.Args[2], os.Args[3])
	}
	if mode == "fixture" {
		return serve(ctx, env("GATEWAY_LISTEN", "127.0.0.1:8081"), gateway.Fixture(), nil)
	}
	if mode != "all" && mode != "control" && mode != "data" && mode != "stdio" {
		return errors.New("use all, control, data, stdio, fixture, or keygen")
	}
	allowPlaintext := os.Getenv("GATEWAY_ALLOW_INSECURE") == "1"
	loopbackBase := "http://127.0.0.1:8080"
	if !allowPlaintext {
		loopbackBase = "https://127.0.0.1:8080"
	}
	publicBase := strings.TrimRight(env("GATEWAY_PUBLIC_URL", loopbackBase), "/")
	if !allowPlaintext && !strings.HasPrefix(publicBase, "https://") {
		return errors.New("HTTPS public URL is required")
	}
	dir := env("GATEWAY_STATE_DIR", ".local")
	dsn := os.Getenv("GATEWAY_DATABASE_URL")
	if dsn != "" && !allowPlaintext {
		parsed, err := url.Parse(dsn)
		if err != nil || parsed.Query().Get("sslmode") != "verify-full" {
			return errors.New("PostgreSQL connections require a URL with sslmode=verify-full")
		}
	}
	if (mode == "control" || mode == "data") && dsn == "" {
		return errors.New("split deployments require PostgreSQL")
	}
	store, err := gateway.OpenStore(ctx, dsn, dir)
	if err != nil {
		return err
	}
	defer store.Close()
	if mode == "control" || mode == "all" {
		if err := store.Migrate(ctx); err != nil {
			return err
		}
	}
	signer, verifier, err := loadKeys(mode, dir, allowPlaintext)
	if err != nil {
		return err
	}
	snapshots := gateway.NewSnapshots(verifier, 24*time.Hour)
	httpClient, tlsClient, err := outboundClient()
	if err != nil {
		return err
	}
	auth := &gateway.Auth{Issuer: os.Getenv("GATEWAY_OAUTH_ISSUER"), Audience: os.Getenv("GATEWAY_OAUTH_AUDIENCE"), JWKS: os.Getenv("GATEWAY_OAUTH_JWKS"), Client: httpClient}
	if tokenPath := os.Getenv("GATEWAY_TOKEN_FILE"); tokenPath != "" {
		var tokens []gateway.Token
		if err := readFile(tokenPath, &tokens); err != nil {
			return err
		}
		if err := auth.SetTokens(tokens); err != nil {
			return err
		}
	}
	if auth.Issuer != "" && !allowPlaintext && (!strings.HasPrefix(auth.Issuer, "https://") || !strings.HasPrefix(auth.JWKS, "https://")) {
		return errors.New("HTTPS is required for issuer and JWKS")
	}
	if mode != "stdio" && os.Getenv("GATEWAY_TOKEN_FILE") == "" && (auth.Issuer == "" || auth.Audience == "" || auth.JWKS == "") {
		return errors.New("configure API tokens or an OAuth issuer, audience, and JWKS URL")
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" || os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != "" {
		shutdown, err := gateway.InitTelemetry(ctx, mode)
		if err != nil {
			return err
		}
		defer func() {
			flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdown(flush)
		}()
	}
	outbound := gateway.Outbound{Client: httpClient, Origins: set(os.Getenv("GATEWAY_ALLOWED_ORIGINS"))}
	for origin := range outbound.Origins {
		if !allowPlaintext && !strings.HasPrefix(origin, "https://") {
			return errors.New("HTTPS is required for approved origins")
		}
	}
	var rpcCredentials credentials.TransportCredentials = credentials.NewTLS(tlsClient)
	if allowPlaintext && os.Getenv("GATEWAY_INSECURE_GRPC") == "1" {
		rpcCredentials = insecure.NewCredentials()
	}
	grpcAdapter := &gateway.GRPC{Targets: set(os.Getenv("GATEWAY_GRPC_TARGETS")), Credentials: rpcCredentials}
	defer grpcAdapter.Close()
	adapters := map[string]gateway.Adapter{"http": gateway.REST{Outbound: outbound}, "grpc": grpcAdapter, "workflow": gateway.WorkflowAdapter{Outbound: outbound}}
	if address := os.Getenv("GATEWAY_TRPC_ADAPTER"); address != "" {
		remote, err := gateway.NewRemoteAdapter(address, rpcCredentials)
		if err != nil {
			return err
		}
		defer remote.Close()
		adapters["trpc"] = remote
	}
	engine := gateway.NewEngine(store, snapshots, adapters)
	if address := os.Getenv("GATEWAY_VALKEY_URL"); address != "" {
		if !allowPlaintext && !strings.HasPrefix(address, "rediss://") {
			return errors.New("TLS is required for the Valkey connection")
		}
		runtime, err := gateway.OpenRuntime(ctx, address)
		if err != nil {
			return err
		}
		defer runtime.Close()
		engine.Runtime = runtime
	}
	if path := os.Getenv("GATEWAY_WEBHOOK_FILE"); path != "" {
		var sources []gateway.EventSource
		if err := readFile(path, &sources); err != nil {
			return err
		}
		if err := engine.SetEventSources(sources); err != nil {
			return err
		}
	}
	onError := func(err error) { logger.Warn("gateway background operation failed", "error", err) }
	interval, err := time.ParseDuration(env("GATEWAY_RECONCILE_INTERVAL", "60s"))
	if err != nil || interval < time.Second {
		return errors.New("reconcile interval must be at least one second")
	}
	updateSnapshot := func() error {
		poll, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		envelope, err := store.Publication(poll)
		if err == nil {
			err = snapshots.Install(envelope, time.Now())
		}
		return err
	}
	if mode == "data" || mode == "stdio" || (mode == "control" && dsn != "") {
		if err := updateSnapshot(); err != nil && mode == "stdio" {
			return err
		}
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := updateSnapshot(); err != nil {
						onError(err)
					}
				}
			}
		}()
	}
	if mode == "data" || mode == "all" {
		engine.RunJobs(ctx)
		go engine.RunHealth(ctx)
	}
	tenants := split(os.Getenv("GATEWAY_TENANTS"))
	if mode == "stdio" {
		tenant := env("GATEWAY_STDIO_TENANT", "demo")
		p, err := auth.Authenticate(ctx, os.Getenv("GATEWAY_STDIO_TOKEN"))
		if err != nil || !p.CanEnter(tenant) {
			return errors.New("stdio requires a credential authorized for the tenant")
		}
		return engine.MCPServer(tenant, p, false).Run(ctx, &mcp.StdioTransport{})
	}
	mux := http.NewServeMux()
	if mode == "data" || mode == "all" {
		engine.MountEvents(mux)
	}
	engine.MountData(mux, gateway.TransportOptions{Auth: auth, PublicBaseURL: publicBase, Tenants: tenants, LegacySSE: os.Getenv("GATEWAY_LEGACY_SSE") == "1"})
	if mode == "control" || mode == "all" {
		controller := gateway.NewController(store, snapshots, signer, outbound, adapters)
		controller.DesiredFile = os.Getenv("GATEWAY_DESIRED_FILE")
		controller.DiscoveryFile = os.Getenv("GATEWAY_DISCOVERY_FILE")
		controller.Canary = os.Getenv("GATEWAY_CANARY") == "1"
		if controller.Canary && dsn == "" {
			return errors.New("canary evaluation requires PostgreSQL")
		}
		gateway.Admin{Controller: controller, Engine: engine, Auth: auth, GitManaged: controller.DesiredFile != ""}.Mount(mux)
		if leaseName := os.Getenv("GATEWAY_KUBE_LEASE"); leaseName != "" {
			go gateway.RunLeasedController(ctx, leaseName, controller, interval, onError)
		} else {
			if err := controller.FenceWorker(ctx); err != nil {
				return err
			}
			if err := controller.Publish(ctx); err != nil {
				return err
			}
			go controller.Run(ctx, interval, onError)
		}
	}
	address := env("GATEWAY_LISTEN", "127.0.0.1:8080")
	var serverTLS *tls.Config
	certFile, keyFile := os.Getenv("GATEWAY_TLS_CERT"), os.Getenv("GATEWAY_TLS_KEY")
	if certFile != "" && keyFile != "" {
		serverTLS = &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certFile, keyFile)
			return &cert, err
		}}
		if _, err := tls.LoadX509KeyPair(certFile, keyFile); err != nil {
			return err
		}
	} else if !allowPlaintext {
		return errors.New("server TLS certificate and key are required")
	}
	logger.Info("gateway listening", "mode", mode, "address", address)
	return serve(ctx, address, mux, serverTLS)
}

func serve(ctx context.Context, address string, handler http.Handler, tlsConfig *tls.Config) error {
	server := &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 65 * time.Second, MaxHeaderBytes: 32 << 10, TLSConfig: tlsConfig}
	go func() {
		<-ctx.Done()
		closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(closing)
	}()
	var err error
	if tlsConfig != nil {
		err = server.ListenAndServeTLS("", "")
	} else {
		err = server.ListenAndServe()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func outboundClient() (*http.Client, *tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if name := os.Getenv("GATEWAY_UPSTREAM_CA"); name != "" {
		roots, err := x509.SystemCertPool()
		if err != nil {
			roots = x509.NewCertPool()
		}
		raw, err := os.ReadFile(name)
		if err != nil || !roots.AppendCertsFromPEM(raw) {
			return nil, nil, errors.New("invalid upstream CA")
		}
		config.RootCAs = roots
	}
	if cert, key := os.Getenv("GATEWAY_UPSTREAM_CERT"), os.Getenv("GATEWAY_UPSTREAM_KEY"); cert != "" && key != "" {
		config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			next, err := tls.LoadX509KeyPair(cert, key)
			return &next, err
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = config.Clone()
	transport.MaxConnsPerHost = 256
	transport.MaxIdleConnsPerHost = 32
	transport.ResponseHeaderTimeout = 8 * time.Second
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, config, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func split(s string) []string {
	var values []string
	for value := range strings.SplitSeq(s, ",") {
		if value = strings.TrimSpace(value); value != "" {
			values = append(values, value)
		}
	}
	return values
}

func set(s string) map[string]bool {
	values := make(map[string]bool)
	for _, value := range split(s) {
		values[value] = true
	}
	return values
}

func readFile(path string, out any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func loadKeys(mode, dir string, dev bool) (ed25519.PrivateKey, ed25519.PublicKey, error) {
	explicitPrivate := os.Getenv("GATEWAY_SIGNING_KEY")
	explicitPublic := os.Getenv("GATEWAY_VERIFY_KEY")
	if !dev && (explicitPublic == "" || ((mode == "all" || mode == "control") && explicitPrivate == "")) {
		return nil, nil, errors.New("explicit snapshot key paths are required")
	}
	privatePath := env("GATEWAY_SIGNING_KEY", filepath.Join(dir, "sign.key"))
	publicPath := env("GATEWAY_VERIFY_KEY", filepath.Join(dir, "verify.key"))
	if mode == "all" || mode == "control" {
		if _, err := os.Stat(privatePath); errors.Is(err, os.ErrNotExist) && dev && explicitPrivate == "" && explicitPublic == "" {
			if err := os.MkdirAll(dir, 0700); err != nil {
				return nil, nil, err
			}
			if err := writeKeys(privatePath, publicPath); err != nil {
				return nil, nil, err
			}
		}
		private, err := readKey(privatePath, ed25519.PrivateKeySize)
		if err != nil {
			return nil, nil, err
		}
		public, err := readKey(publicPath, ed25519.PublicKeySize)
		if err != nil || !ed25519.PrivateKey(private).Public().(ed25519.PublicKey).Equal(ed25519.PublicKey(public)) {
			return nil, nil, errors.New("snapshot key pair mismatch")
		}
		return ed25519.PrivateKey(private), ed25519.PublicKey(public), nil
	}
	public, err := readKey(publicPath, ed25519.PublicKeySize)
	return nil, ed25519.PublicKey(public), err
}

func readKey(path string, size int) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(key) != size {
		return nil, fmt.Errorf("invalid key file %s", path)
	}
	return key, nil
}

func writeKeys(privatePath, publicPath string) error {
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	for _, key := range []struct {
		path string
		data []byte
	}{{privatePath, private}, {publicPath, public}} {
		file, err := os.OpenFile(key.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = file.WriteString(base64.StdEncoding.EncodeToString(key.data) + "\n")
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
