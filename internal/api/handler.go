package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"concurrent-job-processor/internal/job"
)

type Handler struct {
	manager *job.Manager
}

func NewHandler(manager *job.Manager) *Handler {
	return &Handler{manager: manager}
}

type createJobRequest struct {
	Type       string         `json:"type"`
	Payload    map[string]any `json:"payload"`
	MaxRetries int            `json:"max_retries"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/health" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	case r.URL.Path == "/jobs" && r.Method == http.MethodPost:
		h.createJob(w, r)
	case r.URL.Path == "/jobs" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, h.manager.List())
	case strings.HasPrefix(r.URL.Path, "/jobs/") && r.Method == http.MethodGet:
		h.getJob(w, r)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "route not found"})
	}
}

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	var request createJobRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := decoder.Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if strings.TrimSpace(request.Type) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "type is required"})
		return
	}
	if request.MaxRetries < 0 || request.MaxRetries > 10 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "max_retries must be between 0 and 10"})
		return
	}

	created, err := h.manager.Submit(r.Context(), request.Type, request.Payload, request.MaxRetries)
	if err != nil {
		if errors.Is(err, job.ErrQueueClosed) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "server is shutting down"})
			return
		}
		writeJSON(w, http.StatusRequestTimeout, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusAccepted, created)
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/jobs/")
	if id == "" || strings.Contains(id, "/") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid job ID"})
		return
	}

	found, ok := h.manager.Get(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
		return
	}
	writeJSON(w, http.StatusOK, found)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
