// Example receiver, reachable only from the demo Compose network.
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	eventflow "github.com/A3V1/Eventflow/sdk"
)

func main() {
	secret := os.Getenv("WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("Set WEBHOOK_SECRET to the signing secret returned by Subscribe")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /receive", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil || !eventflow.Verify(secret, r.Header, body) {
			http.Error(w, "invalid signature", 401)
			return
		}
		var e struct{ ID, Kind, Type string }
		if json.Unmarshal(body, &e) != nil {
			http.Error(w, "invalid body", 400)
			return
		}
		// A real handler should commit a unique delivery receipt with its business effect.
		log.Printf("verified delivery=%s event=%s kind=%s type=%s", r.Header.Get("X-EventFlow-Delivery"), e.ID, e.Kind, e.Type)
		w.WriteHeader(204)
	})
	addr := os.Getenv("WEBHOOK_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
