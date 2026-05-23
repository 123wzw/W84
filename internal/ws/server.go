package ws

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
	"wsgateway/internal/auth"
	"wsgateway/internal/cluster"
)

var Upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Server struct {
	Hub  *Hub
	Auth *auth.JWTAuthenticator
	Bus  *cluster.Bus
}

func NewServer(authn *auth.JWTAuthenticator) *Server {
	return &Server{
		Hub:  NewHub(),
		Auth: authn,
	}
}

func (s *Server) WithBus(bus *cluster.Bus) *Server {
	s.Bus = bus
	s.Hub.SetPublisher(bus)
	bus.HandleMessage(s.onClusterMessage)
	return s
}

func (s *Server) onClusterMessage(env *cluster.Envelope) {
	msg := GetMessage()
	if err := json.Unmarshal(env.Payload, msg); err != nil {
		PutMessage(msg)
		log.Printf("ws: cluster message unmarshal error: %v", err)
		return
	}
	msg.Topic = env.Topic
	s.Hub.PublishLocal(env.Topic, msg, nil)
}

func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "0"
	}
	return hex.EncodeToString(b[:])
}

func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	tokenStr := s.Auth.TokenFromRequest(r)
	claims, err := s.Auth.Validate(tokenStr)
	if err != nil {
		http.Error(w, "unauthorized: "+err.Error(), http.StatusUnauthorized)
		return
	}

	conn, err := Upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws: upgrade failed: %v", err)
		return
	}

	id := newID()
	client := NewClient(id, claims, conn, s.Hub)
	log.Printf("ws: client connected id=%s uid=%s", id, client.UserID())

	done := make(chan struct{})
	go func() {
		client.WritePump()
		close(done)
	}()
	client.ReadPump()
	<-done

	log.Printf("ws: client disconnected id=%s uid=%s", id, client.UserID())
}

func (s *Server) Health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
