package ws

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"wsgateway/internal/auth"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingInterval   = (pongWait * 9) / 10
	maxMessageSize = 64 * 1024
	sendBufferSize = 256
)

var (
	ackJoinedPayload = []byte(`{"joined":true}`)
	ackLeftPayload   = []byte(`{"left":true}`)
)

type Client struct {
	ID     string
	Claims *auth.Claims

	conn *websocket.Conn
	hub  *Hub
	send chan *Message

	mu      sync.Mutex
	topics  map[string]struct{}
	closed  bool
	closeCh chan struct{}
}

func NewClient(id string, claims *auth.Claims, conn *websocket.Conn, hub *Hub) *Client {
	return &Client{
		ID:      id,
		Claims:  claims,
		conn:    conn,
		hub:     hub,
		send:    make(chan *Message, sendBufferSize),
		topics:  make(map[string]struct{}),
		closeCh: make(chan struct{}),
	}
}

func (c *Client) UserID() string {
	if c.Claims != nil {
		return c.Claims.UserID
	}
	return ""
}

func (c *Client) Send(msg *Message) {
	select {
	case c.send <- msg:
	default:
		PutMessage(msg)
		log.Printf("ws: send buffer full for client %s, dropping message", c.ID)
	}
}

func (c *Client) Join(topic string) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if _, ok := c.topics[topic]; ok {
		c.mu.Unlock()
		return
	}
	c.topics[topic] = struct{}{}
	c.mu.Unlock()

	c.hub.Subscribe(topic, c)
	m := GetMessage()
	m.Type = MsgTypeAck
	m.Topic = topic
	m.Payload = ackJoinedPayload
	c.Send(m)
}

func (c *Client) Leave(topic string) {
	c.mu.Lock()
	if _, ok := c.topics[topic]; !ok {
		c.mu.Unlock()
		return
	}
	delete(c.topics, topic)
	c.mu.Unlock()

	c.hub.Unsubscribe(topic, c)
	m := GetMessage()
	m.Type = MsgTypeAck
	m.Topic = topic
	m.Payload = ackLeftPayload
	c.Send(m)
}

func (c *Client) Topics() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.topics))
	for t := range c.topics {
		out = append(out, t)
	}
	return out
}

func (c *Client) ReadPump() {
	defer c.Close()
	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err,
				websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("ws: read error: %v", err)
			}
			return
		}
		msg := GetMessage()
		if err := json.Unmarshal(data, msg); err != nil {
			PutMessage(msg)
			em := GetMessage()
			em.Type = MsgTypeError
			em.Error = "invalid json"
			c.Send(em)
			continue
		}
		c.handleMessage(msg)
	}
}

func (c *Client) handleMessage(msg *Message) {
	msg.From = c.UserID()
	switch msg.Type {
	case MsgTypeJoin:
		if msg.Topic == "" {
			PutMessage(msg)
			em := GetMessage()
			em.Type = MsgTypeError
			em.Error = "topic required"
			c.Send(em)
			return
		}
		topic := msg.Topic
		PutMessage(msg)
		c.Join(topic)
	case MsgTypeLeave:
		if msg.Topic == "" {
			PutMessage(msg)
			em := GetMessage()
			em.Type = MsgTypeError
			em.Error = "topic required"
			c.Send(em)
			return
		}
		topic := msg.Topic
		PutMessage(msg)
		c.Leave(topic)
	case MsgTypeChat:
		if msg.Topic == "" {
			PutMessage(msg)
			em := GetMessage()
			em.Type = MsgTypeError
			em.Error = "topic required"
			c.Send(em)
			return
		}
		topic := msg.Topic
		c.hub.Publish(topic, msg, c)
		PutMessage(msg)
	default:
		PutMessage(msg)
		em := GetMessage()
		em.Type = MsgTypeError
		em.Error = "unknown message type"
		c.Send(em)
	}
}

func (c *Client) WritePump() {
	ticker := time.NewTicker(pingInterval)
	defer func() {
		ticker.Stop()
		c.Close()
	}()
	for {
		select {
		case msg, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			data, err := json.Marshal(msg)
			PutMessage(msg)
			if err != nil {
				continue
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-c.closeCh:
			return
		}
	}
}

func (c *Client) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	topics := make([]string, 0, len(c.topics))
	for t := range c.topics {
		topics = append(topics, t)
	}
	c.mu.Unlock()

	for _, t := range topics {
		c.hub.Unsubscribe(t, c)
	}
	close(c.send)
	for msg := range c.send {
		PutMessage(msg)
	}
	_ = c.conn.Close()
	select {
	case <-c.closeCh:
	default:
		close(c.closeCh)
	}
}
