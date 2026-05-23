package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"wsgateway/internal/auth"
	"wsgateway/internal/cluster"
	"wsgateway/internal/ws"
)

type tokenReq struct {
	UserID string `json:"user_id"`
	Role   string `json:"role"`
}

func main() {
	addr := flag.String("addr", envOr("ADDR", ":8080"), "listen address")
	secret := flag.String("secret", envOr("JWT_SECRET", "change-me-please-12345"), "JWT signing secret")
	issuer := flag.String("issuer", envOr("JWT_ISSUER", "wsgateway"), "JWT issuer")
	redisAddr := flag.String("redis", envOr("REDIS_ADDR", ""), "Redis address (host:port), empty disables cluster")
	redisPass := flag.String("redis-pass", envOr("REDIS_PASS", ""), "Redis password")
	redisCh := flag.String("redis-channel", envOr("REDIS_CHANNEL", cluster.DefaultChannel), "Redis Pub/Sub channel")
	flag.Parse()

	authn := auth.NewJWTAuthenticator(*secret, *issuer)
	srv := ws.NewServer(authn)

	var bus *cluster.Bus
	if *redisAddr != "" {
		nodeID := cluster.NewNodeID()
		bus = cluster.NewBus(*redisAddr, *redisPass, nodeID, *redisCh)
		srv.WithBus(bus)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		bus.Start(ctx)
		log.Printf("cluster enabled: redis=%s node=%s channel=%s", *redisAddr, nodeID, *redisCh)
	} else {
		log.Printf("cluster disabled (no --redis)")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", srv.Health)
	mux.HandleFunc("/ws", srv.ServeWS)
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req tokenReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.UserID == "" {
			http.Error(w, "invalid request: user_id required", http.StatusBadRequest)
			return
		}
		tok, err := authn.IssueToken(req.UserID, req.Role, 24*time.Hour)
		if err != nil {
			http.Error(w, "issue failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"token": tok})
	})

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("wsgateway listening on %s", *addr)
		if err := http.ListenAndServe(*addr, mux); err != nil {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-sigCh
	log.Printf("shutting down...")
	if bus != nil {
		bus.Stop()
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
