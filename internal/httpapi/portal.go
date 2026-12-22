package httpapi

import (
	"io/fs"
	"net/http"
	"strings"

	"dataops/ui"
)

func withPortal(api http.Handler) (http.Handler, error) {
	dist, err := fs.Sub(ui.Assets, "dist")
	if err != nil {
		return nil, err
	}
	files := http.FileServerFS(dist)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/healthz" || path == "/readyz" || path == "/api" || strings.HasPrefix(path, "/api/") {
			api.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if strings.HasPrefix(path, "/assets/") {
			if info, err := fs.Stat(dist, strings.TrimPrefix(path, "/")); err != nil || info.IsDir() {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			files.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-cache")
		index := r.Clone(r.Context())
		index.URL.Path = "/"
		index.URL.RawPath = ""
		files.ServeHTTP(w, index)
	}), nil
}
