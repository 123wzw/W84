package ws

import (
	"context"
	"encoding/json"
	"sync"
)

type Publisher interface {
	Publish(ctx context.Context, topic string, payload json.RawMessage) error
}

type MessageType string

const (
	MsgTypeJoin    MessageType = "join"
	MsgTypeLeave   MessageType = "leave"
	MsgTypeChat    MessageType = "chat"
	MsgTypeAck     MessageType = "ack"
	MsgTypeError   MessageType = "error"
	MsgTypePresence MessageType = "presence"
)

type Message struct {
	Type    MessageType `json:"type"`
	Topic   string      `json:"topic,omitempty"`
	From    string      `json:"from,omitempty"`
	Payload []byte      `json:"payload,omitempty"`
	Error   string      `json:"error,omitempty"`
	Seq     int64       `json:"seq,omitempty"`

	noCopy struct{}
}

var messagePool = sync.Pool{
	New: func() interface{} {
		return &Message{}
	},
}

func GetMessage() *Message {
	m := messagePool.Get().(*Message)
	m.Type = ""
	m.Topic = ""
	m.From = ""
	m.Payload = nil
	m.Error = ""
	m.Seq = 0
	return m
}

func PutMessage(m *Message) {
	if m == nil {
		return
	}
	messagePool.Put(m)
}

type Hub struct {
	topics    map[string]map[*Client]struct{}
	mu        sync.RWMutex
	publisher Publisher
}

func NewHub() *Hub {
	return &Hub{topics: make(map[string]map[*Client]struct{})}
}

func (h *Hub) SetPublisher(p Publisher) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.publisher = p
}

func (h *Hub) Subscribe(topic string, c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.topics[topic]; !ok {
		h.topics[topic] = make(map[*Client]struct{})
	}
	h.topics[topic][c] = struct{}{}
}

func (h *Hub) Unsubscribe(topic string, c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set, ok := h.topics[topic]; ok {
		delete(set, c)
		if len(set) == 0 {
			delete(h.topics, topic)
		}
	}
}

func (h *Hub) UnsubscribeAll(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for t, set := range h.topics {
		if _, ok := set[c]; ok {
			delete(set, c)
			if len(set) == 0 {
				delete(h.topics, t)
			}
		}
	}
}

func (h *Hub) Publish(topic string, msg *Message, except *Client) {
	h.mu.RLock()
	set, ok := h.topics[topic]
	pub := h.publisher
	if !ok && pub == nil {
		h.mu.RUnlock()
		return
	}
	clients := make([]*Client, 0, len(set))
	for c := range set {
		if c != except {
			clients = append(clients, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range clients {
		c.Send(msg)
	}
	if pub != nil {
		payload, err := json.Marshal(msg)
		if err != nil {
			return
		}
		_ = pub.Publish(context.Background(), topic, payload)
	}
}

func (h *Hub) PublishLocal(topic string, msg *Message, except *Client) {
	h.mu.RLock()
	set, ok := h.topics[topic]
	if !ok {
		h.mu.RUnlock()
		return
	}
	clients := make([]*Client, 0, len(set))
	for c := range set {
		if c != except {
			clients = append(clients, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range clients {
		c.Send(msg)
	}
}

func (h *Hub) Members(topic string) []*Client {
	h.mu.RLock()
	defer h.mu.RUnlock()
	set, ok := h.topics[topic]
	if !ok {
		return nil
	}
	out := make([]*Client, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	return out
}
