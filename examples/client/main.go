package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jkaninda/okapiws"
)

// *********** WebSocket Client Example ***********

func main() {
	config := okapiws.DefaultWSClient()
	config.AutoReconnect = true
	config.ReconnectInitial = 1 * time.Second
	config.ReconnectMax = 30 * time.Second
	config.MaxRetries = 10

	client := okapiws.NewWSClient("ws://localhost:8080/ws").WithConfig(config)

	client.OnConnect(func() {
		log.Println("Connected to server")
		_ = client.SendText("Hello from client!")
	})

	client.OnMessage(func(msg *okapiws.WSMessage) {
		log.Printf("Received [%d]: %s", msg.Type, msg.Data)
	})

	client.OnError(func(err error) {
		log.Printf("Error: %v", err)
	})

	client.OnClose(func() {
		log.Println("Connection closed")
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}

	// Send a message every 5 seconds
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := client.SendText("ping from client"); err != nil {
					log.Printf("Send error: %v", err)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down...")
	cancel()
	if err := client.Close(); err != nil {
		log.Printf("Close error: %v", err)
	}
}
