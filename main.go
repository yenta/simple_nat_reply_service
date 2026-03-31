package main

import (
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
)

func main() {
	sync_subject := "chat.room.myroom"
	async_subject := "fanout.DD"
	sync_payload := []byte("hello from NATS Go YDYD")

	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatalf("cant connect nats: %v", err)
	}
	defer nc.Drain()

	// extra subject listener
	_, err = nc.Subscribe(async_subject, func(msg *nats.Msg) {
		log.Printf("[async] got message: %q", string(msg.Data))
		// do more logic here (analytics, event bus etc.)
	})
	if err != nil {
		log.Fatalf("subscribe %s error: %v", async_subject, err)
	}

	// main request subject
	sub, err := nc.Subscribe(sync_subject, func(msg *nats.Msg) {
		log.Printf("[incoming] %q reply=%q", string(msg.Data), msg.Reply)

		// 1) publish to extra subject first
		payload := []byte("incoming payload: " + string(msg.Data))
		if err := nc.Publish(async_subject, payload); err != nil {
			log.Printf("[async] publish error: %v", err)
		} else {
			log.Printf("[async] published: %q", string(payload))
		}

		// 2) then reply to original requester
		if msg.Reply == "" {
			log.Printf("no reply subject, skipping response")
			return
		}
		respData := sync_payload
		if err := nc.Publish(msg.Reply, respData); err != nil {
			log.Printf("[sync] publish reply error: %v", err)
		} else {
			log.Printf("[sync] replied: %q", respData)
		}
	})
	if err != nil {
		log.Fatalf("subscribe %s error: %v", sync_subject, err)
	}
	defer sub.Unsubscribe()

	fmt.Println("listening, press Ctrl-C to exit")
	select {}
}
