package flow

import (
	"embed"
	"net/http"
)

//go:embed developer/*
var developerFiles embed.FS

func serveDeveloper(m *http.ServeMux) {
	for path, name := range map[string]string{"/developers": "index.html", "/developers/app.js": "app.js", "/developers/app.css": "app.css"} {
		m.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Security-Policy", "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
			w.Header().Set("Cache-Control", "no-store")
			http.ServeFileFS(w, r, developerFiles, "developer/"+name)
		})
	}
}
