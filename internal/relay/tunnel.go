package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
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
	if !protocol.AllowedMethod(r.Method) {
		http.Error(w, "Method not supported",
			http.StatusMethodNotAllowed)
		return
	}

	if r.URL.IsAbs() ||
		r.URL.Host != "" ||
		!strings.HasPrefix(r.RequestURI, "/") ||
		strings.Contains(r.RequestURI, "#") ||
		r.Header.Get("Upgrade") != "" {

		http.Error(w, "Unsupported request",
			http.StatusBadRequest)
		return
	}

	headers, err := protocol.CleanHeaders(r.Header)
	if err != nil {
		http.Error(w, "Headers too large",
			http.StatusRequestHeaderFieldsTooLarge)
		return
	}

	requestDeadline := time.Now().Add(30 * time.Second)

	requestCtx, requestCancel := context.WithDeadline(
		r.Context(),
		requestDeadline,
	)
	defer requestCancel()

	controller := http.NewResponseController(w)

	if err := controller.SetReadDeadline(requestDeadline); err != nil &&
		!errors.Is(err, http.ErrNotSupported) {

		http.Error(w, "Internal server error",
			http.StatusInternalServerError)
		return
	}

	body, err := io.ReadAll(
		http.MaxBytesReader(w, r.Body, protocol.MaxBodySize),
	)

	_ = controller.SetReadDeadline(time.Time{})

	if err != nil {
		var limitErr *http.MaxBytesError

		if errors.As(err, &limitErr) {
			http.Error(w, "Request body too large",
				http.StatusRequestEntityTooLarge)
			return
		}

		if requestCtx.Err() == context.DeadlineExceeded {
			http.Error(w, "Request timed out",
				http.StatusRequestTimeout)
			return
		}

		http.Error(w, "Failed to read request body",
			http.StatusBadRequest)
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

	pending := broker.PendingRequest{
		RequestID:      requestID,
		TunnelID:       session.ID,
		NonceHash:      sha256.Sum256([]byte(nonce)),
		Deadline:       requestDeadline,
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

	ctx, cancel := context.WithTimeout(requestCtx, 5*time.Second)
	defer cancel()

	err = protocol.WriteJSON(ctx, session.ControlConn, work)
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

		requestMsg := protocol.RequestStartMessage{
			Type:        protocol.TypeRequestStart,
			RequestID:   requestID,
			Method:      r.Method,
			EscapedPath: r.URL.EscapedPath(),
			RawQuery:    r.URL.RawQuery,
			Headers:     headers,
			BodyLength:  int64(len(body)),
		}

		err := forwardHTTP(
			requestCtx,
			workConn,
			w,
			requestMsg,
			body,
		)

		if err != nil {
			log.Println("Forwarding failed:", requestID, err)

			if requestCtx.Err() == context.DeadlineExceeded {
				http.Error(w, "Request timed out",
					http.StatusGatewayTimeout)
				return
			}

			http.Error(w, "Request forwarding failed",
				http.StatusBadGateway)
			return
		}

		log.Println("Request completed:", requestID)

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

	con.SetReadLimit(protocol.MaxMessageSize)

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

func forwardHTTP(
	ctx context.Context,
	con *websocket.Conn,
	w http.ResponseWriter,
	msg protocol.RequestStartMessage,
	body []byte,
) error {

	if err := protocol.WriteJSON(ctx, con, msg); err != nil {
		return err
	}

	err := protocol.WriteBody(
		ctx,
		con,
		body,
		protocol.TypeRequestEnd,
		msg.RequestID,
	)
	if err != nil {
		return err
	}

	var response protocol.ResponseStartMessage

	if err := protocol.ReadJSON(ctx, con, &response); err != nil {
		return err
	}

	if response.Type != protocol.TypeResponseStart ||
		response.RequestID != msg.RequestID ||
		response.StatusCode < 200 ||
		response.StatusCode > 599 {

		return fmt.Errorf("invalid response metadata")
	}

	responseBody, err := protocol.ReadBody(
		ctx,
		con,
		response.BodyLength,
		protocol.TypeResponseEnd,
		msg.RequestID,
	)
	if err != nil {
		return err
	}

	headers, err := protocol.CleanHeaders(response.Headers)
	if err != nil {
		return err
	}

	noBody := msg.Method == http.MethodHead ||
		response.StatusCode == http.StatusNoContent ||
		response.StatusCode == http.StatusResetContent ||
		response.StatusCode == http.StatusNotModified

	if noBody && len(responseBody) != 0 {
		return fmt.Errorf("unexpected response body")
	}

	for name, values := range headers {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}

	if !noBody {
		w.Header().Set(
			"Content-Length",
			strconv.Itoa(len(responseBody)),
		)
	} else if response.StatusCode != http.StatusNoContent &&
		response.StatusCode != http.StatusResetContent {

		length := http.Header(response.Headers).Get("Content-Length")

		if n, err := strconv.ParseInt(length, 10, 64); err == nil && n >= 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(n, 10))
		}
	}

	w.WriteHeader(response.StatusCode)

	if !noBody {
		if _, err := w.Write(responseBody); err != nil {
			log.Println("Failed to write visitor response:", err)
		}
	}

	return nil
}
