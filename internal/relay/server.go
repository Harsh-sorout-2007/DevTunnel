package relay

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/broker"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/registry"
	"github.com/coder/websocket"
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

	var reason string

	switch {
	case msg.Type != protocol.TypeRegister:
		reason = "Unsupported message type"

	case msg.ProtocolVersion != protocol.Version:
		reason = "Unsupported protocol version"

	case msg.Mode != protocol.ModeProtected:
		reason = "Unsupported access mode"

	case msg.TTLSeconds <= 0 || msg.TTLSeconds > 7200:
		reason = "Invalid tunnel TTL"
	}

	if reason != "" {
		log.Println("Registration rejected:", reason)
		con.Close(websocket.StatusPolicyViolation, reason)
		return
	}

	tunnelID, err := generateID()
	if err != nil {
		log.Println("Error generating tunnel ID:", err)
		return
	}

	hostname := tunnelID + tunnelSuffix
	accessKey, err := generateSecret()
	if err != nil {
		log.Println("Failed to generate access key:", err)
		return
	}
	response := protocol.RegisteredMessage{
		Type:            protocol.TypeRegistered,
		ProtocolVersion: protocol.Version,
		TunnelID:        tunnelID,
		Hostname:        hostname,
		AccessKey:       accessKey,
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
		ID:            response.TunnelID,
		Mode:          msg.Mode,
		Hostname:      response.Hostname,
		ExpiresAt:     response.ExpiresAt,
		ControlConn:   con,
		AccessKeyHash: sha256.Sum256([]byte(accessKey)),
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

	con.Close(websocket.StatusPolicyViolation, "Unexpected message")
}

func (s *Server) tunnelHandler(w http.ResponseWriter, r *http.Request) {
	hostname := r.Host

	if host, _, err := net.SplitHostPort(hostname); err == nil {
		hostname = host
	}

	hostname = strings.ToLower(hostname)

	tunnelID, found := strings.CutSuffix(hostname, tunnelSuffix)
	if !found || tunnelID == "" {
		http.NotFound(w, r)
		return
	}

	session, exists := s.sessions.Get(tunnelID)

	if !exists || session.Hostname != hostname {
		http.NotFound(w, r)
		return
	}

	keys := r.Header.Values("X-Tunnel-Access-Key")

	if len(keys) != 1 || len(keys[0]) != 64 {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}

	providedHash := sha256.Sum256([]byte(keys[0]))

	if subtle.ConstantTimeCompare(
		providedHash[:],
		session.AccessKeyHash[:],
	) != 1 {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}

	r.Header.Del("X-Tunnel-Access-Key")

	if session.ControlConn == nil {
		http.Error(w, "Agent unavailable", http.StatusServiceUnavailable)
		return
	}

	requestID, err := generateID()
	if err != nil {
		http.Error(w, "Internal server error",
			http.StatusInternalServerError)
		return
	}

	nonce, err := generateSecret()
	if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	now := time.Now()

	requestCtx, requestCancel := context.WithDeadline(r.Context(), now.Add(30*time.Second))
	defer requestCancel()

	pending := broker.PendingRequest{
		RequestID:      requestID,
		TunnelID:       session.ID,
		NonceHash:      sha256.Sum256([]byte(nonce)),
		Deadline:       time.Now().Add(30 * time.Second),
		NonceExpiresAt: time.Now().Add(5 * time.Second),
		WorkConn:       make(chan *websocket.Conn),
		Done:           requestCtx.Done(),
	}

	if !s.requests.Add(pending) {
		http.Error(w, "Failed to register request", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("X-DevTunnel-Request-ID", requestID)

	log.Println("Pending request created:", requestID)

	defer func() {
		s.requests.Remove(requestID)
		log.Println("Pending request removed:", requestID)
	}()

	work := protocol.WorkMessage{
		Type:      protocol.TypeWork,
		RequestID: pending.RequestID,
		Nonce:     nonce,
		Deadline:  pending.Deadline,
	}

	data, err := json.Marshal(work)
	if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = session.ControlConn.Write(ctx, websocket.MessageText, data)
	if err != nil {
		http.Error(w, "Agent unavailable", http.StatusServiceUnavailable)
		return
	}

	log.Println("Work notification sent:", requestID)

	log.Println("Request matched tunnel: ", session.ID)

	setupCtx, setupCancel := context.WithDeadline(
		requestCtx,
		pending.NonceExpiresAt,
	)
	defer setupCancel()

	select {
	case workConn := <-pending.WorkConn:
		defer workConn.CloseNow()

		log.Println("Work connection matched:", requestID)

		err := workConn.Write(
			requestCtx,
			websocket.MessageText,
			[]byte("Work connection accepted"),
		)

		if err != nil {
			http.Error(w, "Work connection failed",
				http.StatusBadGateway)
			return
		}

		workConn.Close(websocket.StatusNormalClosure, "")

		http.Error(w, "Forwarding not implemented",
			http.StatusNotImplemented)

	case <-setupCtx.Done():
		http.Error(w, "Work connection timed out",
			http.StatusGatewayTimeout)
	}
}

func (s *Server) workHandler(w http.ResponseWriter, r *http.Request) {
	con, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}

	handedOff := false

	defer func() {
		if !handedOff {
			con.CloseNow()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	con.SetReadLimit(64 * 1024)

	messageType, data, err := con.Read(ctx)
	if err != nil {
		return
	}

	var auth protocol.WorkAuthMessage

	if messageType != websocket.MessageText || json.Unmarshal(data, &auth) != nil || auth.Type != protocol.TypeWorkAuth {
		con.Close(websocket.StatusPolicyViolation, "Invalid work authentication")
		return
	}

	if _, exists := s.sessions.Get(auth.TunnelID); !exists {
		con.Close(websocket.StatusPolicyViolation, "Invalid session")
		return
	}

	pending, ok := s.requests.Claim(auth.RequestID, auth.TunnelID, auth.Nonce)
	if !ok {
		con.Close(websocket.StatusPolicyViolation, "Work claim rejected")
		return
	}

	select {
	case pending.WorkConn <- con:
		handedOff = true
		log.Println("Work connection claimed:", auth.RequestID)

	case <-pending.Done:
		return

	case <-ctx.Done():
		return
	}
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
