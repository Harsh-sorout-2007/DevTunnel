package main

import (
	"context"
	"log"
	"time"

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

	_, message, err := con.Read(ctx)
	if err != nil {
		log.Println("Error reading message: ", err)
		return
	}

	log.Println("Received:", string(message))

	con.Close(websocket.StatusNormalClosure, "")
}
