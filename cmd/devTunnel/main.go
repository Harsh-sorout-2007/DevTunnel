package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/coder/websocket"
)

func main() {
	url := "ws://127.0.0.1:8081/agent/control"
	workURL := "ws://127.0.0.1:8081/agent/work"

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	con, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		log.Fatal("Connection failed:", err)
	}
	defer con.CloseNow()

	log.Println("Connected to Relay")

	msg := protocol.RegisterMessage{
		Type:            protocol.TypeRegister,
		ProtocolVersion: protocol.Version,
		Mode:            protocol.ModeProtected,
		TTLSeconds:      7200,
	}

	data, err := json.Marshal(msg)
	if err != nil {
		log.Println("Error encoding the message: ", err)
		return
	}

	err = con.Write(ctx, websocket.MessageText, data)
	if err != nil {
		log.Println("Error sending registration: ", err)
		return
	}

	_, message, err := con.Read(ctx)
	if err != nil {
		log.Println("Error reading message: ", err)
		return
	}

	var response protocol.RegisteredMessage

	if err := json.Unmarshal(message, &response); err != nil {
		log.Println("Invalid registration response:", err)
		return
	}

	if response.Type != protocol.TypeRegistered ||
		response.ProtocolVersion != protocol.Version ||
		response.TunnelID == "" ||
		!time.Now().Before(response.ExpiresAt) {

		log.Println("Invalid registration response")
		return
	}
	fmt.Println("Access key:", response.AccessKey)
	log.Println("Tunnel ID:", response.TunnelID)
	log.Println("Expires at:", response.ExpiresAt)
	log.Println("Hostname:", response.Hostname)

	sessionCtx, sessionCancel := context.WithDeadline(
		context.Background(),
		response.ExpiresAt,
	)
	defer sessionCancel()

	log.Println("Tunnel active. Press Ctrl+C to stop.")

	for {
		messageType, data, err := con.Read(sessionCtx)
		if err != nil {
			log.Println("Tunnel connection ended:", err)
			return
		}

		var work protocol.WorkMessage

		if messageType != websocket.MessageText {
			con.Close(websocket.StatusPolicyViolation,
				"Expected text message")
			return
		}

		if err := json.Unmarshal(data, &work); err != nil {
			con.Close(websocket.StatusPolicyViolation,
				"Invalid work message")
			return
		}

		if work.Type != protocol.TypeWork || work.RequestID == "" {
			con.Close(websocket.StatusPolicyViolation,
				"Unsupported message")
			return
		}

		log.Println("Work received:", work.RequestID)
		go handleWork(sessionCtx, workURL, response.TunnelID, work)
	}
}

func handleWork(
	sessionCtx context.Context,
	workURL string,
	tunnelID string,
	work protocol.WorkMessage,
) {
	ctx, cancel := context.WithDeadline(
		sessionCtx,
		work.Deadline,
	)
	defer cancel()

	setupCtx, setupCancel := context.WithTimeout(
		ctx,
		5*time.Second,
	)
	defer setupCancel()

	con, _, err := websocket.Dial(setupCtx, workURL, nil)
	if err != nil {
		log.Println("Work connection failed:", work.RequestID, err)
		return
	}
	defer con.CloseNow()

	auth := protocol.WorkAuthMessage{
		Type:      protocol.TypeWorkAuth,
		TunnelID:  tunnelID,
		RequestID: work.RequestID,
		Nonce:     work.Nonce,
	}

	data, err := json.Marshal(auth)
	if err != nil {
		log.Println("Error encoding work authentication:", err)
		return
	}

	err = con.Write(setupCtx, websocket.MessageText, data)
	if err != nil {
		log.Println("Work authentication failed:", err)
		return
	}

	messageType, message, err := con.Read(ctx)
	if err != nil {
		log.Println("Work response failed:", err)
		return
	}

	if messageType != websocket.MessageText ||
		string(message) != "Work connection accepted" {
		log.Println("Unexpected work response")
		return
	}

	log.Println("Work connection established:", work.RequestID)

	con.Close(websocket.StatusNormalClosure, "")
}
