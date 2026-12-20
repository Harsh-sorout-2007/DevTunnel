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

	_, _, err = con.Read(sessionCtx)
	if err != nil {
		log.Println("Tunnel connection ended:", err)
		return
	}

	con.Close(websocket.StatusPolicyViolation, "Unexpected message")
}
