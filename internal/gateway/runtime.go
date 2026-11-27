package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type Runtime struct{ client *redis.Client }

func OpenRuntime(ctx context.Context, url string) (*Runtime, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	opts.ReadTimeout, opts.WriteTimeout = 2*time.Second, 2*time.Second
	client := redis.NewClient(opts)
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, err
	}
	return &Runtime{client: client}, nil
}

func (r *Runtime) Close() error { return r.client.Close() }

var acquireLimit = redis.NewScript(`
local now = tonumber(redis.call('TIME')[1])
local bucket = KEYS[1] .. ':' .. math.floor(now / 60)
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
if tonumber(redis.call('GET', bucket) or '0') >= tonumber(ARGV[1]) or redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('INCR', bucket)
redis.call('EXPIRE', bucket, 65)
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[3]), ARGV[4])
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]) + 5)
return 1
`)

func (r *Runtime) acquire(ctx context.Context, t Tool) func() {
	root := "gateway:limits:{" + t.Key() + "}"
	id := opaqueID()
	inflight := root + ":inflight"
	ok, err := acquireLimit.Run(ctx, r.client, []string{root + ":rate", inflight}, t.Service.Policy.RatePerMin, t.Service.Policy.MaxInFlight, 360, id).Int()
	if err != nil || ok != 1 {
		return nil
	}
	return func() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = r.client.ZRem(release, inflight, id).Err()
	}
}

type sharedHandle struct {
	Subject string `json:"subject"`
	Tool    string `json:"tool"`
	Digest  string `json:"digest"`
}

func streamKey(id string) string { return "gateway:stream:{" + id + "}" }

func (r *Runtime) createHandle(ctx context.Context, id string, h *Handle) error {
	key := streamKey(id)
	info, _ := json.Marshal(sharedHandle{Subject: h.owner.Subject, Tool: h.tool.Key(), Digest: h.tool.Digest})
	_, err := r.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, key, "info", info, "status", "opening", "cursor", 0, "heartbeat", time.Now().Unix())
		pipe.ExpireAt(ctx, key, h.expires)
		return nil
	})
	return err
}

var setStreamStatus = redis.NewScript(`
local state=redis.call('HGET',KEYS[1],'status')
if state=='open' or state=='opening' then
  redis.call('HSET',KEYS[1],'status',ARGV[1])
  return 1
end
return 0
`)

func (r *Runtime) setStatus(ctx context.Context, id, status string) {
	_ = setStreamStatus.Run(ctx, r.client, []string{streamKey(id)}, status).Err()
}

var appendRecord = redis.NewScript(`
local status=redis.call('HGET',KEYS[1],'status')
if status ~= 'open' and status ~= 'opening' then return -1 end
if redis.call('LLEN',KEYS[2]) >= tonumber(ARGV[1]) then return 0 end
local sequence=redis.call('HINCRBY',KEYS[1],'cursor',1)
local entry=tostring(sequence) .. ' ' .. ARGV[2]
redis.call('RPUSH',KEYS[2],entry)
redis.call('PEXPIRE',KEYS[2],math.max(1,redis.call('PTTL',KEYS[1])))
return sequence
`)

func (r *Runtime) append(ctx context.Context, id string, result Result) error {
	key := streamKey(id)
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		seq, err := appendRecord.Run(ctx, r.client, []string{key, key + ":records"}, streamBuffer, string(raw)).Int()
		if err != nil {
			return err
		}
		if seq > 0 {
			return nil
		}
		if seq < 0 {
			return errors.New("stream closed")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type queuedCommand struct {
	Args map[string]any `json:"arguments,omitempty"`
	Half bool           `json:"half,omitempty"`
}

var enqueueStream = redis.NewScript(`
local state=redis.call('HGET',KEYS[1],'status')
if state~='open' and state~='opening' then return -1 end
if redis.call('HEXISTS',KEYS[1],'half')==1 then return -1 end
if redis.call('LLEN',KEYS[2]) >= tonumber(ARGV[1]) then return 0 end
redis.call('RPUSH',KEYS[2],ARGV[2])
if ARGV[3]=='1' then redis.call('HSET',KEYS[1],'half','1') end
redis.call('PEXPIRE',KEYS[2],math.max(1,redis.call('PTTL',KEYS[1])))
return 1
`)

func (r *Runtime) enqueue(ctx context.Context, id string, command queuedCommand) (int, error) {
	key := streamKey(id)
	raw, err := json.Marshal(command)
	if err != nil {
		return -1, err
	}
	half := 0
	if command.Half {
		half = 1
	}
	return enqueueStream.Run(ctx, r.client, []string{key, key + ":commands"}, streamBuffer, string(raw), half).Int()
}

func (r *Runtime) next(ctx context.Context, id string) (queuedCommand, error) {
	var command queuedCommand
	values, err := r.client.BLPop(ctx, time.Second, streamKey(id)+":commands").Result()
	if err != nil {
		return command, err
	}
	dec := json.NewDecoder(bytes.NewBufferString(values[1]))
	dec.UseNumber()
	err = dec.Decode(&command)
	return command, err
}

var readRecords = redis.NewScript(`
local last=redis.call('HGET',KEYS[1],'cursor')
if not last or tonumber(ARGV[1]) > tonumber(last) then return {} end
local state=redis.call('HGET',KEYS[1],'status')
local heartbeat=tonumber(redis.call('HGET',KEYS[1],'heartbeat') or '0')
if (state=='open' or state=='opening') and tonumber(redis.call('TIME')[1]) - heartbeat > 5 then
  state='interrupted'
  redis.call('HSET',KEYS[1],'status',state)
end
local rows=redis.call('LRANGE',KEYS[2],0,-1)
local out={state,last}
local trim=0
for _,row in ipairs(rows) do
  local seq=tonumber(string.match(row,'^%d+'))
  if seq > tonumber(ARGV[1]) then table.insert(out,row) else trim=trim+1 end
end
if trim>0 then redis.call('LTRIM',KEYS[2],trim,-1) end
return out
`)

func (r *Runtime) streamRead(ctx context.Context, id string, cursor uint64) Result {
	key := streamKey(id)
	values, err := readRecords.Run(ctx, r.client, []string{key, key + ":records"}, cursor).StringSlice()
	if err != nil {
		return failure("gateway", "RUNTIME_UNAVAILABLE", true)
	}
	if len(values) < 2 {
		return failure("gateway", "INVALID_CURSOR", false)
	}
	last, _ := strconv.ParseUint(values[1], 10, 64)
	records := make([]streamRecord, 0, len(values)-2)
	for _, row := range values[2:] {
		index := 0
		for index < len(row) && row[index] != ' ' {
			index++
		}
		if index == len(row) {
			return failure("gateway", "INVALID_RECORD", false)
		}
		seq, _ := strconv.ParseUint(row[:index], 10, 64)
		var result Result
		if err := json.Unmarshal([]byte(row[index+1:]), &result); err != nil {
			return failure("gateway", "INVALID_RECORD", false)
		}
		records = append(records, streamRecord{Cursor: seq, Value: result})
	}
	return Result{Protocol: "gateway", Data: map[string]any{"records": records, "status": values[0], "cursor": last}}
}

func (e *Engine) sharedAction(ctx context.Context, p Identity, tenant, id, action string, cursor uint64, args map[string]any) Result {
	key := streamKey(id)
	raw, err := e.Runtime.client.HGet(ctx, key, "info").Bytes()
	var info sharedHandle
	if err != nil || json.Unmarshal(raw, &info) != nil || p.Subject != info.Subject {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	snap := e.Snapshots.Load(time.Now())
	if snap == nil {
		return failure("gateway", "SNAPSHOT_UNAVAILABLE", true)
	}
	t, ok := snap.Tools[info.Tool]
	if !ok || t.Service.Tenant != tenant || t.Digest != info.Digest || !e.Visible(ctx, p, t) {
		return failure("gateway", "HANDLE_UNAVAILABLE", false)
	}
	event := Event{Tenant: tenant, Subject: hash(p.Subject), Object: t.Name, Action: "stream-" + action, Outcome: "authorized", Trace: id}
	if e.Store.Audit(ctx, event) != nil {
		return failure("gateway", "AUDIT_UNAVAILABLE", true)
	}
	switch action {
	case "read":
		return e.Runtime.streamRead(ctx, id, cursor)
	case "cancel":
		e.Runtime.setStatus(ctx, id, "cancelled")
		return Result{Protocol: "gateway", Data: map[string]any{"status": "cancelled"}}
	case "send", "close":
		if t.Shape != "bidi" && t.Shape != "client-stream" {
			return failure("gateway", "INVALID_STREAM_ACTION", false)
		}
		if action == "send" {
			if code := e.ValidateArgs(t, args); code != "" {
				return failure(t.Service.Protocol, code, false)
			}
		}
		ok, err := e.Runtime.enqueue(ctx, id, queuedCommand{Args: args, Half: action == "close"})
		if err != nil {
			return failure("gateway", "RUNTIME_UNAVAILABLE", true)
		}
		if ok < 0 {
			return failure("gateway", "STREAM_CLOSED", false)
		}
		if ok == 0 {
			return failure("gateway", "BACKPRESSURE", true)
		}
		return Result{Protocol: "gateway", Data: map[string]any{"accepted": true}}
	default:
		return failure("gateway", "INVALID_STREAM_ACTION", false)
	}
}
