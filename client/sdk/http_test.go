package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type jobStore struct {
	mu   sync.Mutex
	jobs []JobResponse
}

func (s *jobStore) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var req JobRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeAPIError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.mu.Lock()
		job := JobResponse{
			ID:     int64(len(s.jobs) + 1),
			Name:   req.Name,
			Status: "queued",
		}
		s.jobs = append(s.jobs, job)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(job)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid job id")
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, job := range s.jobs {
			if job.ID == id {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(job)
				return
			}
		}
		writeAPIError(w, http.StatusNotFound, "job "+strconv.FormatInt(id, 10)+" not found")
	})
	return mux
}

func writeAPIError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorBody{Error: message})
}

func TestEnqueueAndGetJobRoundTrip(t *testing.T) {
	store := &jobStore{}
	server := httptest.NewServer(store.handler())
	t.Cleanup(server.Close)

	client := NewMaqistorHTTPClient(server.URL)
	ctx := context.Background()

	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health() error = %v", err)
	}

	created, err := client.Enqueue(ctx, JobRequest{
		Name:    "email",
		Payload: map[string]any{"to": "a@example.test"},
	})
	if err != nil {
		t.Fatalf("Enqueue() error = %v", err)
	}
	if created.ID != 1 || created.Name != "email" || created.Status != "queued" {
		t.Fatalf("Enqueue() = %#v", created)
	}

	fetched, err := client.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetJob() error = %v", err)
	}
	if fetched != created {
		t.Fatalf("GetJob() = %#v, want %#v", fetched, created)
	}
}

func TestGetJobMapsAPIErrors(t *testing.T) {
	store := &jobStore{}
	server := httptest.NewServer(store.handler())
	t.Cleanup(server.Close)

	client := NewMaqistorHTTPClient(server.URL)
	_, err := client.GetJob(context.Background(), 99)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("GetJob() error = %v, want APIError", err)
	}
	if apiErr.Status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", apiErr.Status)
	}
	if !strings.Contains(apiErr.Message, "99") {
		t.Fatalf("message = %q, want it to mention 99", apiErr.Message)
	}
}

func TestGetJobUsesHTTPStatusWhenBodyIsNotJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "gateway timeout", http.StatusBadGateway)
	}))
	t.Cleanup(server.Close)

	client := NewMaqistorHTTPClient(server.URL)
	_, err := client.GetJob(context.Background(), 1)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("GetJob() error = %v, want APIError", err)
	}
	if apiErr.Status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", apiErr.Status)
	}
	if apiErr.Message != "502 Bad Gateway" {
		t.Fatalf("message = %q, want HTTP status line", apiErr.Message)
	}
	if strings.Contains(apiErr.Message, "invalid character") {
		t.Fatalf("message leaked a JSON parse error: %q", apiErr.Message)
	}
}
