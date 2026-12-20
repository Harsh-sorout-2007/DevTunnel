package relay

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/Harsh-sorout-2007/DevTunnel/internal/registry"
	"github.com/coder/websocket"
)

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
