package main

import (
	"errors"
	"io"
	"log"
	"net/http"
	"time"
)

const maxBodySize = 2 * 1024 * 1024 // 2 MiB

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("POST /echo", echoHandler)

	server := &http.Server{
		Addr:              "127.0.0.1:3000",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Println("Server listening on", server.Addr)

	if err := server.ListenAndServe(); err != nil {
		log.Fatal("Error starting the server: ", err)
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("OK"))
}

func echoHandler(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)

	body, err := io.ReadAll(r.Body)
	if err != nil {
		var sizeErr *http.MaxBytesError

		if errors.As(err, &sizeErr) {
			http.Error(w, "Request body too large",
				http.StatusRequestEntityTooLarge)
			return
		}

		http.Error(w, "Error reading body", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", r.Header.Get("Content-Type"))
	w.Write(body)
}
