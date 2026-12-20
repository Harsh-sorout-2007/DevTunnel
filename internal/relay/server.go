package relay

import (
	"crypto/rand"
	"encoding/hex"
	"net"
	"net/http"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/broker"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/registry"
)

const tunnelSuffix = ".tunnel.test"

type Server struct {
	httpServer *http.Server
	sessions   *registry.Registry
	requests   *broker.Broker
}

func New(addr string) *Server {
	s := &Server{
		sessions: registry.New(),
		requests: broker.New(),
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.healthHandler)
	mux.HandleFunc("GET /agent/control", s.controlHandler)
	mux.HandleFunc("GET /agent/work", s.workHandler)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hostname := r.Host

		if host, _, err := net.SplitHostPort(hostname); err == nil {
			hostname = host
		}

		if hostname == "127.0.0.1" || hostname == "localhost" {
			mux.ServeHTTP(w, r)
			return
		}

		s.tunnelHandler(w, r)
	})
	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	return s

}

func (s *Server) Run() error {
	return s.httpServer.ListenAndServe()
}

func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("OK"))
}

func generateID() (string, error) {
	data := make([]byte, 16)

	if _, err := rand.Read(data); err != nil {
		return "", err
	}

	return hex.EncodeToString(data), nil
}
func generateSecret() (string, error) {
	data := make([]byte, 32)

	if _, err := rand.Read(data); err != nil {
		return "", err
	}

	return hex.EncodeToString(data), nil
}
