// Package httpapi serves a read-only view of approved DataOps metadata.
package httpapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
)

const (
	defaultLimit     = 50
	maxLimit         = 100
	maxResponseBytes = 1 << 20
)

type page struct {
	limit, offset int
}

type collection[T any] struct {
	Status     string `json:"status"`
	Items      []T    `json:"items"`
	NextOffset *int   `json:"next_offset,omitempty"`
}

func list[T any](items []T, status string) func(page) any {
	return func(p page) any {
		start := min(p.offset, len(items))
		end := start + min(p.limit, len(items)-start)
		result := collection[T]{Status: status, Items: items[start:end]}
		if len(result.Items) == 0 {
			result.Items = []T{}
		}
		if end < len(items) {
			result.NextOffset = &end
		}
		return result
	}
}

type handler struct {
	routes map[string]func(page) any
	config func() ConfigView
}

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	switch r.URL.Path {
	case "/healthz", "/readyz":
		writeJSON(w, struct {
			Status string `json:"status"`
		}{Status: "healthy"})
	case "/api/v1/config":
		writeJSON(w, h.config())
	default:
		route, ok := h.routes[r.URL.Path]
		if !ok {
			writeError(w, http.StatusNotFound, "not_found")
			return
		}
		p, ok := parsePage(r.URL.RawQuery)
		if !ok {
			writeError(w, http.StatusBadRequest, "invalid_pagination")
			return
		}
		writeJSON(w, route(p))
	}
}

func parsePage(query string) (page, bool) {
	p := page{limit: defaultLimit}
	values, err := url.ParseQuery(query)
	if err != nil {
		return p, false
	}
	for key, args := range values {
		if len(args) != 1 || args[0] == "" {
			return p, false
		}
		for _, digit := range args[0] {
			if digit < '0' || digit > '9' {
				return p, false
			}
		}
		value, err := strconv.Atoi(args[0])
		if err != nil {
			return p, false
		}
		switch key {
		case "limit":
			if value < 1 || value > maxLimit {
				return p, false
			}
			p.limit = value
		case "offset":
			p.offset = value
		default:
			return p, false
		}
	}
	return p, true
}

func writeError(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error string `json:"error"`
	}{Error: code})
}

func writeJSON(w http.ResponseWriter, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "response_unavailable")
		return
	}
	if len(body) > maxResponseBytes {
		writeError(w, http.StatusUnprocessableEntity, "response_limit_exceeded")
		return
	}
	_, _ = w.Write(body)
}
