package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type DiscoverySource struct {
	Kind           string `json:"kind"`
	URL            string `json:"url"`
	Tenant         string `json:"tenant"`
	Prefix         string `json:"prefix,omitempty"`
	CredentialFile string `json:"credentialFile,omitempty"`
	DefaultOwner   string `json:"defaultOwner,omitempty"`
	DefaultPolicy  Policy `json:"defaultPolicy,omitempty"`
}

func (c *Controller) runDiscovery(ctx context.Context) {
	var sources []DiscoverySource
	if err := readJSON(c.DiscoveryFile, &sources); err != nil {
		_ = c.Store.Audit(ctx, Event{Action: "discover", Outcome: "configuration_unavailable"})
		return
	}
	for _, source := range sources {
		if ctx.Err() != nil {
			return
		}
		fetch, cancel := context.WithTimeout(ctx, 8*time.Second)
		candidates, err := c.discover(fetch, source)
		cancel()
		if err != nil {
			_ = c.Store.Audit(ctx, Event{Tenant: source.Tenant, Action: "discover", Outcome: "source_unavailable", Object: hash(source.URL)})
			continue
		}
		for _, s := range candidates {
			s.Tenant = source.Tenant
			if s.Owner == "" {
				s.Owner = source.DefaultOwner
			}
			if !validPolicy(s.Policy) {
				s.Policy = source.DefaultPolicy
			}
			if s.Version == 0 {
				s.Version = 1
			}
			if err := c.ValidateService(s); err != nil {
				_ = c.Store.Audit(ctx, Event{Tenant: source.Tenant, Action: "discover", Outcome: "candidate_rejected", Object: hash(s.Source)})
				continue
			}
			_, _ = c.Store.Update(ctx, nil, c.Fence, Event{Tenant: s.Tenant, Object: s.Key(), Action: "discover", Outcome: "accepted"}, func(state *State) error {
				if _, exists := state.Services[s.Key()]; exists {
					return ErrConflict
				}
				if state.Discovered == nil {
					state.Discovered = make(map[string]string)
				}
				state.Services[s.Key()] = s
				state.Discovered[s.Key()] = hash(source)
				return nil
			})
		}
	}
}

func (c *Controller) discover(ctx context.Context, source DiscoverySource) ([]Service, error) {
	if !identifier.MatchString(source.Tenant) {
		return nil, errors.New("discovery tenant required")
	}
	u, err := c.Outbound.Validate(source.URL)
	if err != nil {
		return nil, err
	}
	var secret string
	if source.CredentialFile != "" {
		raw, err := os.ReadFile(source.CredentialFile)
		if err != nil {
			return nil, err
		}
		secret = strings.TrimSpace(string(raw))
	}
	read := func(method string, u *url.URL, body any, target any) error {
		var raw []byte
		if body != nil {
			raw, _ = json.Marshal(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(raw))
		if err != nil {
			return err
		}
		if secret != "" {
			switch source.Kind {
			case "consul":
				req.Header.Set("X-Consul-Token", secret)
			case "etcd":
				req.Header.Set("Authorization", secret)
			default:
				req.Header.Set("Authorization", "Bearer "+secret)
			}
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := c.Outbound.Client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK || res.Header.Get("X-Consul-Results-Filtered-By-ACLs") == "true" {
			return fmt.Errorf("discovery read HTTP %d or incomplete result", res.StatusCode)
		}
		payload, err := readBounded(res.Body, maxSchemaBytes)
		if err != nil {
			return err
		}
		return json.Unmarshal(payload, target)
	}
	var candidates []Service
	add := func(raw string) error {
		if raw == "" {
			return nil
		}
		var candidate Service
		if err := json.Unmarshal([]byte(raw), &candidate); err != nil {
			return err
		}
		candidates = append(candidates, candidate)
		return nil
	}
	switch source.Kind {
	case "manifest", "idl":
		err = read(http.MethodGet, u, nil, &candidates)
	case "kubernetes":
		for index := 0; index < 10; index++ {
			var listing struct {
				Metadata struct {
					Continue string `json:"continue"`
				} `json:"metadata"`
				Items []struct {
					Metadata struct {
						Annotations map[string]string `json:"annotations"`
					} `json:"metadata"`
				} `json:"items"`
			}
			if err = read(http.MethodGet, u, nil, &listing); err != nil {
				return nil, err
			}
			for _, item := range listing.Items {
				if err := add(item.Metadata.Annotations["mcp-gateway.io/service"]); err != nil {
					return nil, err
				}
			}
			if listing.Metadata.Continue == "" {
				return candidates, nil
			}
			query := u.Query()
			query.Set("continue", listing.Metadata.Continue)
			u.RawQuery = query.Encode()
		}
		return nil, errors.New("Kubernetes discovery hit pagination limit")
	case "consul":
		u.Path = strings.TrimSuffix(u.Path, "/") + "/v1/catalog/services"
		var listing map[string][]string
		if err = read(http.MethodGet, u, nil, &listing); err != nil {
			return nil, err
		}
		if len(listing) > 512 {
			return nil, errors.New("Consul discovery listing exceeds limit")
		}
		for name, tags := range listing {
			if !includes(tags, "mcp-gateway") || !identifier.MatchString(name) {
				continue
			}
			u.Path = strings.Replace(u.Path, "/v1/catalog/services", "/v1/catalog/service/"+name, 1)
			var entries []struct {
				Meta map[string]string `json:"ServiceMeta"`
			}
			if err = read(http.MethodGet, u, nil, &entries); err != nil {
				return nil, err
			}
			u.Path = strings.Replace(u.Path, "/v1/catalog/service/"+name, "/v1/catalog/services", 1)
			for _, entry := range entries {
				if err := add(entry.Meta["mcp-gateway"]); err != nil {
					return nil, err
				}
			}
		}
	case "etcd":
		prefix := []byte(source.Prefix)
		if len(prefix) == 0 || len(prefix) > 128 {
			return nil, errors.New("etcd discovery prefix required")
		}
		end := []byte(source.Prefix)
		for i := len(end) - 1; i >= 0; i-- {
			if end[i] != 255 {
				end[i]++
				end = end[:i+1]
				break
			}
		}
		u.Path = strings.TrimSuffix(u.Path, "/") + "/v3/kv/range"
		input := map[string]any{"key": base64.StdEncoding.EncodeToString(prefix), "range_end": base64.StdEncoding.EncodeToString(end), "limit": 512}
		var listing struct {
			More bool `json:"more"`
			KVs  []struct {
				Value []byte `json:"value"`
			} `json:"kvs"`
		}
		if err = read(http.MethodPost, u, input, &listing); err != nil {
			return nil, err
		}
		if listing.More {
			return nil, errors.New("etcd discovery listing exceeds limit")
		}
		for _, record := range listing.KVs {
			if err := add(string(record.Value)); err != nil {
				return nil, err
			}
		}
	default:
		return nil, errors.New("unsupported discovery source")
	}
	return candidates, err
}

func includes(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
