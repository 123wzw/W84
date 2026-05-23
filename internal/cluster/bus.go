package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const DefaultChannel = "wsgateway:broadcast"

type Envelope struct {
	NodeID  string          `json:"nid"`
	Topic   string          `json:"topic"`
	Payload json.RawMessage `json:"payload"`
}

type Publisher interface {
	Publish(ctx context.Context, topic string, payload json.RawMessage) error
}

type MessageHandler func(env *Envelope)

type Bus struct {
	nodeID  string
	channel string
	rdb     *redis.Client
	handler MessageHandler

	mu      sync.RWMutex
	running bool
	cancel  context.CancelFunc
}

func NewNodeID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "node"
	}
	return hex.EncodeToString(b[:])
}

func NewBus(addr, password, nodeID, channel string) *Bus {
	if channel == "" {
		channel = DefaultChannel
	}
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       0,
	})
	return &Bus{
		nodeID:  nodeID,
		channel: channel,
		rdb:     rdb,
	}
}

func (b *Bus) NodeID() string { return b.nodeID }

func (b *Bus) Publish(ctx context.Context, topic string, payload json.RawMessage) error {
	env := Envelope{
		NodeID:  b.nodeID,
		Topic:   topic,
		Payload: payload,
	}
	data, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return b.rdb.Publish(ctx, b.channel, data).Err()
}

func (b *Bus) HandleMessage(h MessageHandler) {
	b.handler = h
}

func (b *Bus) Start(parent context.Context) {
	b.mu.Lock()
	if b.running {
		b.mu.Unlock()
		return
	}
	b.running = true
	ctx, cancel := context.WithCancel(parent)
	b.cancel = cancel
	b.mu.Unlock()

	go b.subscribeLoop(ctx)
}

func (b *Bus) Stop() {
	b.mu.Lock()
	if !b.running {
		b.mu.Unlock()
		return
	}
	b.running = false
	if b.cancel != nil {
		b.cancel()
	}
	b.mu.Unlock()
	_ = b.rdb.Close()
}

func (b *Bus) subscribeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		sub := b.rdb.Subscribe(ctx, b.channel)
		ch := sub.Channel()

		for msg := range ch {
			var env Envelope
			if err := json.Unmarshal([]byte(msg.Payload), &env); err != nil {
				log.Printf("cluster: malformed envelope: %v", err)
				continue
			}
			if env.NodeID == b.nodeID {
				continue
			}
			if b.handler != nil {
				b.handler(&env)
			}
		}

		_ = sub.Close()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
