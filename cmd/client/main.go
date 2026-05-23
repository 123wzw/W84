package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"syscall"

	"github.com/gorilla/websocket"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "server addr")
	token := flag.String("token", "", "JWT token")
	topic := flag.String("topic", "room.default", "topic to join")
	flag.Parse()

	u := url.URL{Scheme: "ws", Host: *addr, Path: "/ws", RawQuery: "token=" + *token}
	log.Printf("connecting to %s", u.String())

	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer c.Close()

	join := map[string]interface{}{"type": "join", "topic": *topic}
	if err := c.WriteJSON(join); err != nil {
		log.Fatal(err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		for {
			_, msg, err := c.ReadMessage()
			if err != nil {
				log.Printf("read err: %v", err)
				return
			}
			var pretty map[string]interface{}
			_ = json.Unmarshal(msg, &pretty)
			b, _ := json.MarshalIndent(pretty, "", "  ")
			fmt.Println("recv:", string(b))
		}
	}()

	<-stop
	log.Println("closing")
	_ = c.WriteJSON(map[string]interface{}{"type": "leave", "topic": *topic})
}
