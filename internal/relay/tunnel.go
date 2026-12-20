package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/broker"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/coder/websocket"
)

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
