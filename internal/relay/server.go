package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/registry"
	"github.com/coder/websocket"
)

type Server struct {
	httpServer *http.Server
	sessions   *registry.Registry
}

func New(addr string) *Server {
	s := &Server{
		sessions: registry.New(),
	}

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

	con.SetReadLimit(64 * 1024)

	messageType, data, err := con.Read(ctx)
	if err != nil {
		log.Println("Error reading registration:", err)
		return
	}

	var msg protocol.RegisterMessage

	if messageType != websocket.MessageText {
		con.Close(websocket.StatusPolicyViolation, "Expected text message")
		return
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		log.Println("Registration rejected: invalid JSON")
		con.Close(websocket.StatusPolicyViolation, "Invalid registration")
		return
	}

	tunnelID, err := generateTunnelID()
	if err != nil {
		log.Println("Error generating tunnel ID:", err)
		return
	}

	response := protocol.RegisteredMessage{
		Type:            protocol.TypeRegistered,
		ProtocolVersion: protocol.Version,
		TunnelID:        tunnelID,
		ExpiresAt: time.Now().UTC().Add(
			time.Duration(msg.TTLSeconds) * time.Second,
		),
	}

	data, err = json.Marshal(response)
	if err != nil {
		log.Println("Error encoding response:", err)
		return
	}

	session := registry.Session{
		ID:        response.TunnelID,
		Mode:      msg.Mode,
		ExpiresAt: response.ExpiresAt,
	}

	if !s.sessions.Add(session) {
		con.Close(websocket.StatusInternalError, "Registration failed")
		return
	}

	log.Println("Session registered:", session.ID)

	defer func() {
		s.sessions.Remove(session.ID)
		log.Println("Session removed:", session.ID)
	}()

	err = con.Write(ctx, websocket.MessageText, data)
	if err != nil {
		log.Println("Error sending message:", err)
		return
	}

	sessionCtx, sessionCancel := context.WithDeadline(
		context.Background(),
		session.ExpiresAt,
	)
	defer sessionCancel()

	_, _, err = con.Read(sessionCtx)
	if err != nil {
		log.Println("Session ended:", session.ID)
		return
	}

	// No further application messages are supported yet.
	con.Close(websocket.StatusPolicyViolation, "Unexpected message")
}

func generateTunnelID() (string, error) {
	data := make([]byte, 16)

	if _, err := rand.Read(data); err != nil {
		return "", err
	}

	return hex.EncodeToString(data), nil
}
