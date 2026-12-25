package main

import (
	"context"
	"log"
	"os"

	eventflow "github.com/A3V1/Eventflow/sdk"
)

func main() {
	c := eventflow.Client{BaseURL: os.Getenv("EVENTFLOW_URL"), APIKey: os.Getenv("EVENTFLOW_KEY")}
	if c.BaseURL == "" {
		c.BaseURL = "http://127.0.0.1:8080"
	}
	if c.APIKey == "" {
		log.Fatal("Set EVENTFLOW_KEY to a publisher key")
	}
	event, err := eventflow.NewEvent("cart-42", "cart.created", map[string]any{"items": 2})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Publish(context.Background(), event); err != nil {
		log.Fatal(err)
	}
	log.Println("accepted", event.ID)
}
