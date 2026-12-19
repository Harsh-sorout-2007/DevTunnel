package main

import (
	"log"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/relay"
)

func main() {
	addr := "127.0.0.1:8081"

	server := relay.New(addr)

	log.Println("Relay listening on", addr)

	if err := server.Run(); err != nil {
		log.Fatal("Error starting relay:", err)
	}
}
