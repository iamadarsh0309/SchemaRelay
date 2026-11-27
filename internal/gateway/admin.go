package gateway

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Admin struct {
	Controller *Controller
	Engine     *Engine
	Auth       *Auth
	GitManaged bool
}

type adminAction func(http.ResponseWriter, *http.Request, Identity)

func (a Admin) Mount(mux *http.ServeMux) {
	const prefix = "/admin/v1/{tenant}"
	mux.HandleFunc("GET "+prefix+"/services", a.protect("admin:read", a.list))
	mux.HandleFunc("PUT "+prefix+"/services/{service}", a.protect("admin:write", a.putService))
	mux.HandleFunc("POST "+prefix+"/validate", a.protect("admin:write", a.validate))
	mux.HandleFunc("GET "+prefix+"/tools", a.protect("admin:read", a.list))
	mux.HandleFunc("GET "+prefix+"/reports", a.protect("admin:read", a.list))
	mux.HandleFunc("GET "+prefix+"/proposals", a.protect("admin:read", a.list))
	mux.HandleFunc("GET "+prefix+"/health", a.protect("admin:read", a.list))
	mux.HandleFunc("GET "+prefix+"/diff", a.protect("admin:read", a.list))
	mux.HandleFunc("GET "+prefix+"/audit", a.protect("admin:read", a.audit))
	mux.HandleFunc("POST "+prefix+"/tools/{tool}/proposals", a.protect("admin:write", a.propose))
	mux.HandleFunc("POST "+prefix+"/proposals/{proposal}/approve", a.protect("admin:approve", a.approve))
	mux.HandleFunc("POST "+prefix+"/tools/{tool}/disable", a.protect("admin:write", a.disable))
	mux.HandleFunc("POST "+prefix+"/tools/{tool}/deprecate", a.protect("admin:write", a.deprecate))
	mux.HandleFunc("POST "+prefix+"/tools/{tool}/invalidate-cache", a.protect("admin:write", a.invalidateCache))
	mux.HandleFunc("POST "+prefix+"/tools/{tool}/dry-run", a.protect("admin:read", a.dryRun))
	mux.HandleFunc("GET /admin", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
		_, _ = w.Write([]byte(adminPage))
	})
}

func (a Admin) invalidateCache(w http.ResponseWriter, r *http.Request, p Identity) {
	key := r.PathValue("tenant") + "/" + r.PathValue("tool")
	a.mutate(w, r, p, key, "invalidate-cache", func(s *State) error {
		tool, ok := s.Tools[key]
		if !ok {
			return ErrMissing
		}
		if !owner(p, tool.Service) {
			return errForbidden
		}
		if s.CacheEpoch == nil {
			s.CacheEpoch = make(map[string]uint64)
		}
		s.CacheEpoch[key]++
		return nil
	})
}

func (a Admin) protect(scope string, action adminAction) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		p, err := a.Auth.Authenticate(r.Context(), bearer(r))
		if err != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if !p.CanEnter(r.PathValue("tenant")) || !p.HasScope(scope) || (!p.HasRole("operator") && !p.HasRole("owner")) {
			writeError(w, http.StatusForbidden, "forbidden")
			return
		}
		action(w, r, p)
	}
}

func (a Admin) list(w http.ResponseWriter, r *http.Request, _ Identity) {
	state, err := a.Controller.Store.Read(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "registry unavailable")
		return
	}
	w.Header().Set("ETag", `"`+strconv.FormatUint(state.Revision, 10)+`"`)
	tenant := r.PathValue("tenant")
	suffix := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	out := make(map[string]any)
	switch suffix {
	case "services":
		for id, s := range state.Services {
			if s.Tenant == tenant {
				out[id] = s
			}
		}
	case "tools":
		for id, t := range state.Tools {
			if t.Service.Tenant == tenant {
				out[id] = t
			}
		}
	case "proposals":
		for id, p := range state.Proposals {
			if strings.HasPrefix(p.Tool, tenant+"/") {
				out[id] = p
			}
		}
	case "reports", "health", "diff":
		for id, report := range state.Reports {
			if strings.HasPrefix(id, tenant+"/") {
				switch suffix {
				case "health":
					out[id] = map[string]any{"ready": report.HealthReady, "checkedAt": report.ObservedAt}
				case "diff":
					out[id] = report.Drift
				default:
					out[id] = report
				}
			}
		}
	}
	keys := slices.Sorted(maps.Keys(out))
	keys = slices.DeleteFunc(keys, func(key string) bool { return key <= r.URL.Query().Get("after") })
	next := ""
	if len(keys) > 100 {
		keys = keys[:100]
		next = keys[len(keys)-1]
	}
	items := make([]any, 0, len(keys))
	for _, key := range keys {
		items = append(items, map[string]any{"id": key, "value": out[key]})
	}
	writeResponse(w, http.StatusOK, map[string]any{"revision": state.Revision, "items": items, "next": next})
}

func (a Admin) putService(w http.ResponseWriter, r *http.Request, p Identity) {
	var service Service
	if !readBody(w, r, &service) {
		return
	}
	service.Tenant, service.ID = r.PathValue("tenant"), r.PathValue("service")
	if a.GitManaged {
		if err := a.Controller.ValidateService(service); err != nil {
			writeError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		writeResponse(w, http.StatusAccepted, map[string]any{"desiredPatch": service, "owner": p.Subject})
		return
	}
	if err := a.Controller.ValidateService(service); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	a.mutate(w, r, p, service.Key(), "service-put", func(next *State) error {
		if old, ok := next.Services[service.Key()]; ok && !owner(p, old) {
			return errForbidden
		}
		next.Services[service.Key()] = service
		return nil
	})
}

func (a Admin) validate(w http.ResponseWriter, r *http.Request, _ Identity) {
	var service Service
	if !readBody(w, r, &service) {
		return
	}
	service.Tenant = r.PathValue("tenant")
	_, report, err := a.Controller.Validate(r.Context(), service)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeResponse(w, http.StatusOK, report)
}

var errForbidden = errors.New("forbidden")
var errPrerequisite = errors.New("approval prerequisites are incomplete")

func owner(p Identity, s Service) bool {
	return p.HasRole("operator") || (p.HasRole("owner") && s.Owner == p.Subject)
}

func (a Admin) propose(w http.ResponseWriter, r *http.Request, p Identity) {
	key := r.PathValue("tenant") + "/" + r.PathValue("tool")
	id := opaqueID()
	if supplied := r.Header.Get("Idempotency-Key"); supplied != "" && len(supplied) <= 128 {
		id = hash([]string{p.Subject, key, supplied})[:32]
	}
	a.mutate(w, r, p, key, "enable-propose", func(s *State) error {
		tool, ok := s.Tools[key]
		if !ok {
			return ErrMissing
		}
		if !owner(p, tool.Service) {
			return errForbidden
		}
		if _, exists := s.Proposals[id]; !exists {
			s.Proposals[id] = Proposal{ID: id, Tool: key, Digest: tool.Digest, Proposer: p.Subject, State: "pending"}
		}
		return nil
	}, id)
}

func (a Admin) approve(w http.ResponseWriter, r *http.Request, p Identity) {
	id := r.PathValue("proposal")
	tenant := r.PathValue("tenant")
	a.mutate(w, r, p, id, "enable-approve", func(s *State) error {
		proposal, ok := s.Proposals[id]
		if !ok || !strings.HasPrefix(proposal.Tool, tenant+"/") {
			return ErrMissing
		}
		tool, ok := s.Tools[proposal.Tool]
		if !ok {
			return ErrMissing
		}
		if !owner(p, tool.Service) || (tool.Service.HighRisk && proposal.Proposer == p.Subject) {
			return errForbidden
		}
		if proposal.State == "approved" {
			return nil
		}
		if s.Revoked[proposal.Tool] || proposal.Digest != tool.Digest {
			return ErrConflict
		}
		report := s.Reports[tool.Service.Key()]
		if tool.Service.Owner == "" || !validPolicy(tool.Service.Policy) || !report.SourceAvailable ||
			!report.HealthReady || !slices.Contains(report.Tools, tool.Name) ||
			(tool.Sunset != nil && !time.Now().Before(*tool.Sunset)) {
			return errPrerequisite
		}
		proposal.State, tool.State = "approved", "enabled"
		s.Proposals[id], s.Tools[proposal.Tool] = proposal, tool
		return nil
	}, id)
}

func (a Admin) disable(w http.ResponseWriter, r *http.Request, p Identity) {
	key := r.PathValue("tenant") + "/" + r.PathValue("tool")
	a.mutate(w, r, p, key, "emergency-disable", func(s *State) error {
		tool, ok := s.Tools[key]
		if !ok {
			return ErrMissing
		}
		if !owner(p, tool.Service) {
			return errForbidden
		}
		s.Revoked[key] = true
		tool.State = "disabled"
		s.Tools[key] = tool
		return nil
	})
}

func (a Admin) deprecate(w http.ResponseWriter, r *http.Request, p Identity) {
	var body struct {
		Notice string    `json:"notice"`
		Sunset time.Time `json:"sunsetAt"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Notice == "" || len(body.Notice) > 512 || !time.Now().Before(body.Sunset) {
		writeError(w, http.StatusBadRequest, "notice and future sunset required")
		return
	}
	key := r.PathValue("tenant") + "/" + r.PathValue("tool")
	a.mutate(w, r, p, key, "deprecate", func(s *State) error {
		tool, ok := s.Tools[key]
		if !ok {
			return ErrMissing
		}
		if !owner(p, tool.Service) {
			return errForbidden
		}
		tool.Deprecated, tool.Sunset = body.Notice, &body.Sunset
		s.Tools[key] = tool
		return nil
	})
}

func (a Admin) dryRun(w http.ResponseWriter, r *http.Request, p Identity) {
	var args map[string]any
	if !readBody(w, r, &args) {
		return
	}
	result := a.Engine.Call(r.Context(), p, r.PathValue("tenant"), r.PathValue("tool"), args, CallOptions{DryRun: true})
	writeResponse(w, http.StatusOK, result)
}

func (a Admin) audit(w http.ResponseWriter, r *http.Request, _ Identity) {
	events, err := a.Controller.Store.Events(r.Context(), r.PathValue("tenant"), 100)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "audit unavailable")
		return
	}
	writeResponse(w, http.StatusOK, map[string]any{"items": events})
}

func (a Admin) mutate(w http.ResponseWriter, r *http.Request, p Identity, object, action string, change func(*State) error, id ...string) {
	var expected *uint64
	if raw := r.Header.Get("If-Match"); raw != "" {
		revision, err := strconv.ParseUint(strings.Trim(raw, `"`), 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid revision")
			return
		}
		expected = &revision
	}
	c := a.Controller
	state, err := c.Store.Update(r.Context(), expected, nil, Event{
		Subject: hash(p.Subject), Tenant: r.PathValue("tenant"), Object: object, Action: action, Outcome: "accepted",
	}, change)
	switch {
	case errors.Is(err, ErrMissing):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, errForbidden):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, errPrerequisite):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "registry unavailable")
	default:
		c.Wake()
		response := map[string]any{"revision": state.Revision}
		if len(id) > 0 {
			response["proposal"] = id[0]
		}
		writeResponse(w, http.StatusAccepted, response)
	}
}

func readBody(w http.ResponseWriter, r *http.Request, out any) bool {
	body, err := readBounded(r.Body, maxBodyBytes)
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "request too large")
		return false
	}
	if err := json.Unmarshal(body, out); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeResponse(w, status, map[string]string{"error": message})
}

func writeResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

const adminPage = `<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>MCP Gateway Admin</title>
<style>body{margin:3rem auto;max-width:64rem;padding:0 1.25rem;background:#f6f7f9;color:#141923;font:16px system-ui}main{background:white;border:1px solid #d8dce3;border-radius:12px;padding:1.5rem}form{display:grid;gap:.9rem}label{display:grid;gap:.3rem}input,select,textarea,button{font:inherit;padding:.55rem}button{background:#182f74;color:white;border:0;border-radius:5px;cursor:pointer}pre{overflow:auto;white-space:pre-wrap;min-height:3rem}h1{letter-spacing:-.03em}</style>
<main><h1>MCP Gateway Admin</h1>
<form id="request">
<label>Tenant<input name="tenant" required pattern="[a-z][a-z0-9-]{0,31}" value="demo"></label>
<label>Access token<input name="token" type="password" required autocomplete="off"></label>
<label>Action<select name="action">
<option value="GET tools">List tools</option><option value="GET services">List services</option><option value="GET proposals">List proposals</option>
<option value="GET reports">Onboarding reports</option><option value="GET health">Health</option><option value="GET diff">Schema diff</option><option value="GET audit">Audit</option>
<option value="PUT services/{id}">Register service</option><option value="POST validate">Validate service</option>
<option value="POST tools/{id}/proposals">Propose enablement</option><option value="POST proposals/{id}/approve">Approve proposal</option>
<option value="POST tools/{id}/dry-run">Dry-run call</option><option value="POST tools/{id}/deprecate">Deprecate tool</option>
<option value="POST tools/{id}/disable">Emergency disable</option></select></label>
<label>Service, tool, or proposal ID<input name="id"></label>
<label>JSON request body<textarea name="body" rows="5">{}</textarea></label>
<button>Submit</button>
</form><pre id="result" aria-live="polite"></pre></main>
<script>document.querySelector('form').addEventListener('submit',async event=>{
event.preventDefault();const form=new FormData(event.target);
const [method,route]=form.get('action').split(' ');
const output=document.querySelector('#result');
const url='/admin/v1/'+encodeURIComponent(form.get('tenant'))+'/'+route.replace('{id}',encodeURIComponent(form.get('id')));
try {const response=await fetch(url,{method,headers:{Authorization:'Bearer '+form.get('token'),'Content-Type':'application/json'},body:method==='GET'?undefined:form.get('body')});output.textContent=response.status+'\n'+JSON.stringify(await response.json(),null,2);}
catch(error){output.textContent=error.message;}
});</script></html>`
