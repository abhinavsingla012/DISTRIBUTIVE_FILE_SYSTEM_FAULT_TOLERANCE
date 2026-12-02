package master

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

// Handler returns the master's HTTP API.
func (m *Master) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req proto.HeartbeatRequest
		if !decode(w, r, &req) {
			return
		}
		cmds, err := m.heartbeat(req)
		reply(w, proto.HeartbeatResponse{Commands: cmds}, err)
	})
	mux.HandleFunc("POST /v1/allocate", func(w http.ResponseWriter, r *http.Request) {
		var req proto.AllocateRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := m.allocate(req)
		reply(w, resp, err)
	})
	mux.HandleFunc("POST /v1/commit", func(w http.ResponseWriter, r *http.Request) {
		var req proto.CommitRequest
		if !decode(w, r, &req) {
			return
		}
		reply(w, struct{}{}, m.commit(req))
	})
	mux.HandleFunc("GET /v1/file", func(w http.ResponseWriter, r *http.Request) {
		fi, err := m.lookup(r.URL.Query().Get("name"))
		reply(w, fi, err)
	})
	mux.HandleFunc("DELETE /v1/file", func(w http.ResponseWriter, r *http.Request) {
		reply(w, struct{}{}, m.remove(r.URL.Query().Get("name")))
	})
	mux.HandleFunc("GET /v1/files", func(w http.ResponseWriter, r *http.Request) {
		reply(w, m.list(r.URL.Query().Get("prefix")), nil)
	})
	mux.HandleFunc("POST /v1/bad-replica", func(w http.ResponseWriter, r *http.Request) {
		var req proto.BadReplicaRequest
		if !decode(w, r, &req) {
			return
		}
		reply(w, struct{}{}, m.reportBad(req))
	})
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		reply(w, m.status(), nil)
	})
	return mux
}

// Block reports from large nodes can be big; anything else is small.
const maxRequestBody = 64 << 20

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody)).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, proto.ErrorResponse{Error: "bad request: " + err.Error()})
		return false
	}
	return true
}

func reply(w http.ResponseWriter, v any, err error) {
	if err != nil {
		status := http.StatusInternalServerError
		var ae *apiError
		if errors.As(err, &ae) {
			status = ae.status
		}
		writeJSON(w, status, proto.ErrorResponse{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
