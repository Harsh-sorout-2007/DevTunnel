package relay

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

type Server struct {
	httpServer *http.Server
}

func New(addr string) *Server {
	s := &Server{}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.healthHandler)
	mux.HandleFunc("GET /agent/control", s.controlHandler)

	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           mux,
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

func (s *Server) controlHandler(w http.ResponseWriter, r *http.Request) {
	con, err := websocket.Accept(w, r, nil)
	if err != nil {
		log.Println("WebSocket connection failed:", err)
		return
	}
	defer con.CloseNow()

	log.Println("Connection Accepted")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = con.Write(ctx, websocket.MessageText, []byte("Connected to DevTunnel Relay"))
	if err != nil {
		log.Println("Error sending message:", err)
		return
	}
	con.Close(websocket.StatusNormalClosure, "")
}
