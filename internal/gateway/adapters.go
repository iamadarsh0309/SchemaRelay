package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"
)

const maxSchemaBytes = 4 << 20
const maxBodyBytes = 1 << 20

type Result struct {
	Data      any               `json:"data,omitempty"`
	Protocol  string            `json:"protocol"`
	Status    int               `json:"status,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Code      string            `json:"code,omitempty"`
	Retryable bool              `json:"retryable,omitempty"`
	Details   any               `json:"details,omitempty"`
}

func failure(protocol, code string, retryable bool) Result {
	return Result{Protocol: protocol, Code: code, Retryable: retryable}
}

type Adapter interface {
	Describe(context.Context, Service, []byte) ([]Tool, error)
	Invoke(context.Context, Tool, map[string]any) Result
	CheckHealth(context.Context, Service) bool
}

func compileSchema(raw []byte) (*jsonschema.Schema, error) {
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(localSchemaOnly{})
	if err = compiler.AddResource("https://schema.invalid/tool", document); err != nil {
		return nil, err
	}
	return compiler.Compile("https://schema.invalid/tool")
}

type localSchemaOnly struct{}

func (localSchemaOnly) Load(string) (any, error) {
	return nil, errors.New("external JSON Schema references are disabled")
}

type Outbound struct {
	Client  *http.Client
	Origins map[string]bool
}

func (o Outbound) Validate(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Host == "" || u.Fragment != "" ||
		(u.Scheme != "https" && u.Scheme != "http") || !o.Origins[strings.ToLower(u.Scheme+"://"+u.Host)] {
		return nil, errors.New("endpoint origin is not approved")
	}
	return u, nil
}

func (o Outbound) Fetch(ctx context.Context, source string) ([]byte, error) {
	u, err := o.Validate(source)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	res, err := o.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("schema source returned HTTP %d", res.StatusCode)
	}
	return readBounded(res.Body, maxSchemaBytes)
}

func (o Outbound) CheckHealth(ctx context.Context, s Service) bool {
	u, err := o.Validate(s.Endpoint)
	if err != nil {
		return false
	}
	if s.HealthPath == "" {
		return false
	}
	u.Path, u.RawPath, u.RawQuery = s.HealthPath, "", ""
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return false
	}
	res, err := o.Client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err == nil && int64(len(data)) > limit {
		err = errors.New("payload exceeds configured limit")
	}
	return data, err
}

type REST struct{ Outbound }

func (r REST) Describe(_ context.Context, s Service, raw []byte) ([]Tool, error) {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if version, _ := doc["openapi"].(string); !strings.HasPrefix(version, "3.") {
		return nil, errors.New("OpenAPI 3 document required")
	}
	paths, _ := doc["paths"].(map[string]any)
	tools := make([]Tool, 0)
	seen := make(map[string]bool)
	for _, route := range slices.Sorted(maps.Keys(paths)) {
		item, err := resolveObject(paths[route], doc)
		if err != nil {
			return nil, err
		}
		for _, method := range []string{"get", "head", "options", "post", "put", "patch", "delete", "trace"} {
			op, ok := item[method].(map[string]any)
			if !ok {
				continue
			}
			opID, _ := op["operationId"].(string)
			if opID == "" {
				opID = method + "-" + strings.Trim(route, "/")
			}
			t, err := restTool(s, route, method, opID, op, item, doc)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", opID, err)
			}
			if seen[t.Name] {
				return nil, fmt.Errorf("generated tool name collision: %s", t.Name)
			}
			seen[t.Name] = true
			tools = append(tools, t)
		}
	}
	return tools, nil
}

var invalidToolName = regexp.MustCompile(`[^a-z0-9_-]+`)

func toolName(s Service, operation string) string {
	name := s.ID + "-" + strings.Trim(invalidToolName.ReplaceAllString(strings.ToLower(operation), "-"), "-") + fmt.Sprintf("-v%d", s.Version)
	if len(name) > 128 {
		return name[:110] + "-" + hash(name)[:16]
	}
	return name
}

func restTool(s Service, route, method, opID string, op, item, doc map[string]any) (Tool, error) {
	t := Tool{Service: s, Name: toolName(s, opID), Operation: opID, Method: strings.ToUpper(method), Path: route, Shape: "unary", State: "disabled"}
	t.Description, _ = op["description"].(string)
	if t.Description == "" {
		t.Description, _ = op["summary"].(string)
	}
	props := make(map[string]any)
	required := []string{}
	paramByKey := make(map[string]map[string]any)
	for _, raw := range []any{item["parameters"], op["parameters"]} {
		list, _ := raw.([]any)
		for _, value := range list {
			p, err := resolveObject(value, doc)
			if err != nil {
				return Tool{}, err
			}
			name, _ := p["name"].(string)
			loc, _ := p["in"].(string)
			if name == "" || (loc != "path" && loc != "query" && loc != "header") {
				return Tool{}, errors.New("unsupported parameter location or name")
			}
			if loc == "header" && !publicRequestHeader(name) {
				continue
			}
			if loc == "header" {
				name = http.CanonicalHeaderKey(name)
				p = maps.Clone(p)
				p["name"] = name
			}
			paramByKey[loc+"/"+name] = p
		}
	}
	for _, loc := range []string{"path", "query", "header"} {
		group := make(map[string]any)
		needed := []string{}
		for _, key := range slices.Sorted(maps.Keys(paramByKey)) {
			p := paramByKey[key]
			if p["in"] != loc {
				continue
			}
			name := p["name"].(string)
			schema, err := normalizeSchema(p["schema"], doc, 0)
			if err != nil {
				return Tool{}, err
			}
			style, _ := p["style"].(string)
			if style == "" {
				style = "simple"
				if loc == "query" {
					style = "form"
				}
			}
			explode, ok := p["explode"].(bool)
			if !ok {
				explode = style == "form" || style == "deepObject"
			}
			if !slices.Contains([]string{"simple", "label", "matrix", "form", "spaceDelimited", "pipeDelimited", "deepObject"}, style) {
				return Tool{}, fmt.Errorf("unsupported parameter style %s", style)
			}
			t.Parameters = append(t.Parameters, Parameter{Name: name, Location: loc, Style: style, Explode: explode})
			group[name] = schema
			if p["required"] == true || loc == "path" {
				needed = append(needed, name)
			}
		}
		if len(group) != 0 {
			props[loc] = objectSchema(group, needed)
			if len(needed) != 0 {
				required = append(required, loc)
			}
		}
	}
	if op["requestBody"] != nil {
		body, err := resolveObject(op["requestBody"], doc)
		if err != nil {
			return Tool{}, err
		}
		t.MediaType, props["body"], err = mediaSchema(body, doc)
		if err != nil {
			return Tool{}, err
		}
		if body["required"] == true {
			required = append(required, "body")
		}
	}
	t.Input, _ = json.Marshal(objectSchema(props, required))
	responses, _ := op["responses"].(map[string]any)
	if len(responses) == 0 {
		return Tool{}, errors.New("operation responses are missing")
	}
	normalizedResponses, err := normalizeSchema(responses, doc, 0)
	if err != nil {
		return Tool{}, err
	}
	t.Output, _ = json.Marshal(normalizedResponses)
	t.Digest = operationDigest(t)
	_, err = compileSchema(t.Input)
	return t, err
}

func operationDigest(t Tool) string {
	return hash([]any{t.Input, t.Output, t.Method, t.Path, t.Parameters, t.MediaType, t.Shape, t.Descriptor})
}

func objectSchema(props map[string]any, required []string) map[string]any {
	out := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func mediaSchema(body, doc map[string]any) (string, any, error) {
	content, _ := body["content"].(map[string]any)
	types := slices.Sorted(maps.Keys(content))
	if len(types) == 0 {
		return "", nil, errors.New("missing media type")
	}
	media := types[0]
	if _, ok := content["application/json"]; ok {
		media = "application/json"
	}
	entry, _ := content[media].(map[string]any)
	switch {
	case isJSON(media):
		schema, err := normalizeSchema(entry["schema"], doc, 0)
		return media, schema, err
	case strings.HasPrefix(media, "text/"):
		return media, map[string]any{"type": "string"}, nil
	default:
		return "", nil, fmt.Errorf("unsupported request media type %s", media)
	}
}

func resolveObject(value any, doc map[string]any) (map[string]any, error) {
	seen := make(map[string]bool)
	for {
		object, ok := value.(map[string]any)
		if !ok {
			return nil, errors.New("expected OpenAPI object")
		}
		ref, _ := object["$ref"].(string)
		if ref == "" {
			return object, nil
		}
		if !strings.HasPrefix(ref, "#/") || seen[ref] {
			return nil, errors.New("external or cyclic OpenAPI reference")
		}
		seen[ref] = true
		value = doc
		for part := range strings.SplitSeq(ref[2:], "/") {
			node, _ := value.(map[string]any)
			value = node[strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")]
		}
	}
}

func normalizeSchema(raw any, doc map[string]any, depth int) (any, error) {
	if depth > 48 {
		return nil, errors.New("schema references or nesting exceed limit")
	}
	switch x := raw.(type) {
	case map[string]any:
		if _, ok := x["$ref"]; ok {
			resolved, err := resolveObject(x, doc)
			if err != nil {
				return nil, err
			}
			x = resolved
		}
		out := make(map[string]any, len(x))
		for k, v := range x {
			child, err := normalizeSchema(v, doc, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = child
		}
		if out["nullable"] == true {
			if name, ok := out["type"].(string); ok {
				out["type"] = []string{name, "null"}
			}
			delete(out, "nullable")
		}
		for _, name := range []string{"Min", "Max"} {
			key := "exclusive" + name + "imum"
			limit := strings.ToLower(name) + "imum"
			if flag, ok := out[key].(bool); ok {
				delete(out, key)
				if flag && out[limit] != nil {
					out[key] = out[limit]
					delete(out, limit)
				}
			}
		}
		return out, nil
	case []any:
		list := make([]any, len(x))
		for i, value := range x {
			child, err := normalizeSchema(value, doc, depth+1)
			if err != nil {
				return nil, err
			}
			list[i] = child
		}
		return list, nil
	case nil:
		return map[string]any{}, nil
	default:
		return raw, nil
	}
}

func (r REST) Invoke(ctx context.Context, t Tool, args map[string]any) Result {
	u, err := r.Validate(t.Service.Endpoint)
	if err != nil {
		return failure("http", "ROUTE_UNAVAILABLE", false)
	}
	route := t.Path
	query := u.Query()
	header := http.Header{}
	if user, ok := args["header"].(map[string]any); ok {
		for name, value := range user {
			if publicRequestHeader(name) {
				header.Set(name, fmt.Sprint(value))
			}
		}
	}
	for _, p := range t.Parameters {
		values, _ := args[p.Location].(map[string]any)
		value, ok := values[p.Name]
		if !ok {
			continue
		}
		switch p.Location {
		case "path":
			route = strings.ReplaceAll(route, "{"+p.Name+"}", url.PathEscape(serializePart(p, value)))
		case "query":
			queryPart(query, p, value)
		case "header":
			header.Set(p.Name, serializePart(p, value))
		}
	}
	if strings.ContainsAny(route, "{}") {
		return failure("http", "INVALID_ARGUMENT", false)
	}
	u.RawPath = strings.TrimSuffix(u.EscapedPath(), "/") + "/" + strings.TrimPrefix(route, "/")
	u.Path, err = url.PathUnescape(u.RawPath)
	if err != nil || strings.Contains(u.RawPath, "\\") || hasDotSegment(u.Path) {
		return failure("http", "INVALID_ARGUMENT", false)
	}
	u.RawQuery = query.Encode()
	var payload []byte
	if body, ok := args["body"]; ok {
		if isJSON(t.MediaType) {
			payload, err = json.Marshal(body)
		} else {
			payload = []byte(fmt.Sprint(body))
		}
		if err != nil {
			return failure("http", "INVALID_ARGUMENT", false)
		}
		header.Set("Content-Type", t.MediaType)
	}
	req, err := http.NewRequestWithContext(ctx, t.Method, u.String(), bytes.NewReader(payload))
	if err != nil {
		return failure("http", "INVALID_ARGUMENT", false)
	}
	req.Header = header
	response, err := r.Client.Do(req)
	if err != nil {
		return failure("http", "UPSTREAM_UNAVAILABLE", true)
	}
	defer response.Body.Close()
	out := Result{Protocol: "http", Status: response.StatusCode, Headers: make(map[string]string)}
	for _, key := range []string{"Content-Type", "ETag", "Last-Modified", "Retry-After", "Vary", "Cache-Control", "Content-Language"} {
		if value := response.Header.Get(key); value != "" {
			out.Headers[key] = value
		}
	}
	raw, err := readBounded(response.Body, maxBodyBytes)
	if err != nil {
		return failure("http", "UPSTREAM_RESPONSE_LIMIT", false)
	}
	if len(raw) > 0 {
		if isJSON(out.Headers["Content-Type"]) {
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if decoder.Decode(&out.Data) != nil || decoder.Decode(new(any)) != io.EOF {
				return failure("http", "INVALID_UPSTREAM_JSON", false)
			}
		} else if strings.HasPrefix(out.Headers["Content-Type"], "text/") {
			out.Data = string(raw)
		} else {
			out.Data = map[string]string{"base64": base64.StdEncoding.EncodeToString(raw)}
		}
	}
	if out.Status >= 400 {
		out.Code = "UPSTREAM_HTTP"
		out.Retryable = out.Status == 502 || out.Status == 503 || out.Status == 504
	}
	return out
}

func isJSON(media string) bool {
	media, _, _ = strings.Cut(media, ";")
	media = strings.ToLower(strings.TrimSpace(media))
	return media == "application/json" || strings.HasSuffix(media, "+json")
}

func hasDotSegment(p string) bool {
	for segment := range strings.SplitSeq(p, "/") {
		if segment == "." || segment == ".." {
			return true
		}
	}
	return strings.HasSuffix(path.Clean(p), "/..")
}

func publicRequestHeader(name string) bool {
	name = strings.ToLower(name)
	return !strings.HasPrefix(name, "proxy-") && !strings.HasPrefix(name, "x-forwarded-") &&
		!slices.Contains([]string{"authorization", "host", "cookie", "connection", "upgrade", "content-length", "transfer-encoding", "te", "trailer", "forwarded", "content-type"}, name)
}

func serializePart(p Parameter, value any) string {
	parts := []string{}
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			parts = append(parts, fmt.Sprint(item))
		}
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(v)) {
			if p.Explode {
				parts = append(parts, key+"="+fmt.Sprint(v[key]))
			} else {
				parts = append(parts, key, fmt.Sprint(v[key]))
			}
		}
	default:
		parts = append(parts, fmt.Sprint(value))
	}
	switch p.Style {
	case "label":
		if p.Explode {
			return "." + strings.Join(parts, ".")
		}
		return "." + strings.Join(parts, ",")
	case "matrix":
		if p.Explode {
			switch value.(type) {
			case map[string]any:
				return ";" + strings.Join(parts, ";")
			case []any:
				return ";" + p.Name + "=" + strings.Join(parts, ";"+p.Name+"=")
			}
		}
		return ";" + p.Name + "=" + strings.Join(parts, ",")
	case "spaceDelimited":
		return strings.Join(parts, " ")
	case "pipeDelimited":
		return strings.Join(parts, "|")
	default:
		return strings.Join(parts, ",")
	}
}

func queryPart(query url.Values, p Parameter, value any) {
	if p.Explode {
		switch v := value.(type) {
		case []any:
			for _, item := range v {
				query.Add(p.Name, fmt.Sprint(item))
			}
			return
		case map[string]any:
			for _, key := range slices.Sorted(maps.Keys(v)) {
				if p.Style == "deepObject" {
					query.Add(p.Name+"["+key+"]", fmt.Sprint(v[key]))
				} else {
					query.Add(key, fmt.Sprint(v[key]))
				}
			}
			return
		}
	}
	query.Add(p.Name, serializePart(p, value))
}
