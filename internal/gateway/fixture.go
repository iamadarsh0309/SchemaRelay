package gateway

import "net/http"

func Fixture() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /api.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fixtureSchema))
	})
	mux.HandleFunc("GET /widgets/{id}", func(w http.ResponseWriter, r *http.Request) {
		const etag = `"v1"`
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		writeResponse(w, http.StatusOK, map[string]any{"id": r.PathValue("id"), "label": r.URL.Query().Get("label")})
	})
	return mux
}

const fixtureSchema = `{
 "openapi":"3.1.0","info":{"title":"Widget fixture","version":"1.0.0"},
 "paths":{"/widgets/{id}":{"get":{"operationId":"get-widget","summary":"Read a widget",
 "parameters":[{"name":"id","in":"path","required":true,"schema":{"type":"string"}},
 {"name":"label","in":"query","schema":{"type":"string"}},
 {"name":"If-None-Match","in":"header","schema":{"type":"string"}}],
 "responses":{"200":{"description":"Found","content":{"application/json":{"schema":{"type":"object"}}}},"304":{"description":"Unmodified"}}}}}
}`
