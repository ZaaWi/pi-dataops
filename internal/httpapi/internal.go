package httpapi

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"dataops/internal/config"
	"dataops/internal/pipelines"
)

// InternalHandler is served on the operations listener.
func InternalHandler(store *config.ConfigStore, token string, trigger func() error) http.Handler {
	expected := sha256.Sum256([]byte(token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		switch r.URL.Path {
		case "/api/internal/config", "/api/internal/pipelines/run":
		default:
			writeError(w, http.StatusNotFound, "not_found")
			return
		}
		if _, present := r.Header["Origin"]; present {
			writeError(w, http.StatusForbidden, "origin_forbidden")
			return
		}
		if token == "" {
			writeError(w, http.StatusServiceUnavailable, "operations_unavailable")
			return
		}
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || !validBearer(auth[0], expected) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}

		if r.URL.Path == "/api/internal/pipelines/run" {
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
				return
			}
			switch err := trigger(); {
			case errors.Is(err, pipelines.ErrRunning):
				writeError(w, http.StatusConflict, "pipeline_running")
			case err != nil:
				writeError(w, http.StatusServiceUnavailable, "pipeline_unavailable")
			default:
				w.WriteHeader(http.StatusAccepted)
			}
			return
		}

		switch r.Method {
		case http.MethodGet:
			writeJSON(w, store.Current())
		case http.MethodPut:
			putConfig(w, r, store)
		default:
			w.Header().Set("Allow", "GET, PUT")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		}
	})
}

func validBearer(header string, expected [sha256.Size]byte) bool {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return false
	}
	actual := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(actual[:], expected[:]) == 1
}

func putConfig(w http.ResponseWriter, r *http.Request, store *config.ConfigStore) {
	body := http.MaxBytesReader(w, r.Body, config.MaxConfigBytes)
	defer body.Close()
	next, err := config.DecodeRuntime(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	current, err := store.Update(next)
	switch {
	case errors.Is(err, config.ErrVersionConflict):
		writeError(w, http.StatusConflict, "version_conflict")
	case errors.Is(err, config.ErrInvalidSettings):
		writeError(w, http.StatusBadRequest, err.Error())
	case err != nil:
		writeError(w, http.StatusInternalServerError, "config_persistence_failed")
	default:
		writeJSON(w, current)
	}
}
