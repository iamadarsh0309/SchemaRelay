package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type EventSource struct {
	Tenant    string `json:"tenant"`
	Name      string `json:"name"`
	Tool      string `json:"tool"`
	SecretHex string `json:"secretHex"`
	key       []byte
}

func (e *Engine) SetEventSources(sources []EventSource) error {
	if len(sources) > 0 && e.Runtime == nil {
		return errors.New("webhook sources require Valkey")
	}
	configs := make(map[string]EventSource)
	for _, source := range sources {
		key, err := hex.DecodeString(source.SecretHex)
		if err != nil || len(key) < 32 || !identifier.MatchString(source.Tenant) || !identifier.MatchString(source.Name) || source.Tool == "" {
			return errors.New("invalid event source configuration")
		}
		source.SecretHex, source.key = "", key
		id := source.Tenant + "/" + source.Name
		if _, ok := configs[id]; ok {
			return errors.New("duplicate event source")
		}
		configs[id] = source
	}
	e.EventSources = configs
	return nil
}

var appendEvent = redis.NewScript(`
if redis.call('EXISTS', KEYS[2])==1 then return '' end
local sequence=redis.call('XADD',KEYS[1],'MAXLEN',64,'*','data',ARGV[1])
redis.call('SET',KEYS[2],'1','EX',600)
redis.call('EXPIRE',KEYS[1],600)
return sequence
`)

func eventStream(tenant, source string) string {
	return "gateway:events:{" + tenant + "/" + source + "}"
}

func (e *Engine) MountEvents(mux *http.ServeMux) {
	if e.Runtime == nil || len(e.EventSources) == 0 {
		return
	}
	mux.HandleFunc("POST /events/{tenant}/{source}", e.receiveEvent)
}

func (e *Engine) receiveEvent(w http.ResponseWriter, r *http.Request) {
	tenant, name := r.PathValue("tenant"), r.PathValue("source")
	source, ok := e.EventSources[tenant+"/"+name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	rawTime := r.Header.Get("X-Gateway-Timestamp")
	delivery := r.Header.Get("X-Gateway-Delivery")
	signature, err := hex.DecodeString(r.Header.Get("X-Gateway-Signature"))
	seconds, timeErr := strconv.ParseInt(rawTime, 10, 64)
	elapsed := time.Since(time.Unix(seconds, 0))
	if err != nil || timeErr != nil || elapsed < -5*time.Minute || elapsed > 5*time.Minute ||
		!identifier.MatchString(delivery) || len(signature) != sha256.Size {
		writeError(w, http.StatusUnauthorized, "invalid webhook signature")
		return
	}
	snap := e.Snapshots.Load(time.Now())
	if snap == nil {
		writeError(w, http.StatusServiceUnavailable, "event route unavailable")
		return
	}
	tool, ok := snap.Tools[tenant+"/"+source.Tool]
	if !ok || (tool.Sunset != nil && !time.Now().Before(*tool.Sunset)) {
		http.NotFound(w, r)
		return
	}
	blocked, err := e.Store.Denied(r.Context(), tool.Key())
	if blocked || err != nil {
		writeError(w, http.StatusServiceUnavailable, "event route unavailable")
		return
	}
	payload, err := readBounded(r.Body, tool.Service.Policy.MaxBytes)
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "event exceeds size limit")
		return
	}
	mac := hmac.New(sha256.New, source.key)
	_, _ = mac.Write([]byte(rawTime + "." + delivery + "."))
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		writeError(w, http.StatusUnauthorized, "invalid webhook signature")
		return
	}
	if matchesDenyText(payload, tool.Service.Policy.DeniedText) {
		writeError(w, http.StatusUnprocessableEntity, "event blocked")
		return
	}
	release := e.acquire(r.Context(), tool)
	if release == nil {
		writeError(w, http.StatusTooManyRequests, "event capacity unavailable")
		return
	}
	defer release()
	if err := e.Store.Audit(r.Context(), Event{Tenant: tenant, Object: name, Action: "webhook", Outcome: "verified", Trace: hash(delivery)}); err != nil {
		writeError(w, http.StatusServiceUnavailable, "audit unavailable")
		return
	}
	key := eventStream(tenant, name)
	id, err := appendEvent.Run(r.Context(), e.Runtime.client, []string{key, key + ":delivery:" + delivery}, string(payload)).Text()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "event storage unavailable")
		return
	}
	writeResponse(w, http.StatusAccepted, map[string]any{"cursor": id, "duplicate": id == ""})
}

type EventRecord struct {
	Cursor string          `json:"cursor"`
	Data   json.RawMessage `json:"data"`
}

func (e *Engine) ReadEvents(ctx context.Context, p Identity, tenant, name, after string) Result {
	source, ok := e.EventSources[tenant+"/"+name]
	if !ok || e.Runtime == nil {
		return failure("gateway", "EVENT_SOURCE_UNAVAILABLE", false)
	}
	snap := e.Snapshots.Load(time.Now())
	if snap == nil {
		return failure("gateway", "SNAPSHOT_UNAVAILABLE", true)
	}
	tool, ok := snap.ToolFor(tenant+"/"+source.Tool, p)
	if !ok || !e.Visible(ctx, p, tool) {
		return failure("gateway", "EVENT_SOURCE_UNAVAILABLE", false)
	}
	start := "-"
	if after != "" {
		ms, seq, ok := strings.Cut(after, "-")
		_, a := strconv.ParseUint(ms, 10, 64)
		_, b := strconv.ParseUint(seq, 10, 64)
		if !ok || a != nil || b != nil {
			return failure("gateway", "INVALID_CURSOR", false)
		}
		start = "(" + after
	}
	result, err := e.Runtime.client.XRangeN(ctx, eventStream(tenant, name), start, "+", 16).Result()
	if err != nil {
		return failure("gateway", "EVENT_STORAGE_UNAVAILABLE", true)
	}
	rows := make([]EventRecord, 0, len(result))
	for _, record := range result {
		value, _ := record.Values["data"].(string)
		if matchesDenyText([]byte(value), tool.Service.Policy.DeniedText) {
			return failure("gateway", "CONTENT_BLOCKED", false)
		}
		rows = append(rows, EventRecord{Cursor: record.ID, Data: json.RawMessage(value)})
		after = record.ID
	}
	return Result{Protocol: "gateway", Data: map[string]any{"records": rows, "cursor": after}}
}
