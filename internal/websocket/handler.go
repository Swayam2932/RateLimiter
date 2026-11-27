package websocket

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/example/distributed-rate-limiter/internal/engine"
	netwebsocket "golang.org/x/net/websocket"
)

type Checker interface {
	Check(context.Context, engine.Request) (engine.Result, error)
}

type ClientIDFunc func(*http.Request) string
type MessageFunc func(context.Context, []byte) ([]byte, error)

type Handler struct {
	Limiter         Checker
	ClientID        ClientIDFunc
	Endpoint        string
	MaxMessageBytes int
	OnMessage       MessageFunc
}

func NewHandler(limiter Checker) *Handler {
	return &Handler{
		Limiter:         limiter,
		Endpoint:        "/v1/ws",
		MaxMessageBytes: 1 << 20,
		ClientID: func(req *http.Request) string {
			if id := req.Header.Get("X-Client-ID"); id != "" {
				return id
			}
			return req.URL.Query().Get("client_id")
		},
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if h.Limiter == nil {
		http.Error(w, "rate limiter is not configured", http.StatusServiceUnavailable)
		return
	}
	clientID := ""
	if h.ClientID != nil {
		clientID = h.ClientID(req)
	}
	if strings.TrimSpace(clientID) == "" {
		http.Error(w, "client ID is required", http.StatusBadRequest)
		return
	}
	endpoint := h.Endpoint
	if endpoint == "" {
		endpoint = req.URL.Path
	}
	result, err := h.Limiter.Check(req.Context(), engine.Request{ClientID: clientID, Endpoint: endpoint, Cost: 1})
	if err != nil {
		http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
		return
	}
	if !result.Allowed {
		if result.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(result.RetryAfter.Seconds()))))
		}
		http.Error(w, "connection rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	maxMessageBytes := h.MaxMessageBytes
	if maxMessageBytes <= 0 {
		maxMessageBytes = 1 << 20
	}
	websocketHandler := netwebsocket.Handler(func(conn *netwebsocket.Conn) {
		conn.MaxPayloadBytes = maxMessageBytes
		for {
			var payload []byte
			if err := netwebsocket.Message.Receive(conn, &payload); err != nil {
				return
			}
			messageResult, err := h.Limiter.Check(context.Background(), engine.Request{
				ClientID: clientID, Endpoint: strings.TrimSuffix(endpoint, "/") + "/message", Cost: 1,
			})
			if err != nil {
				_ = netwebsocket.Message.Send(conn, []byte(`{"error":"rate limiter unavailable"}`))
				return
			}
			if !messageResult.Allowed {
				_ = netwebsocket.Message.Send(conn, []byte(`{"error":"message rate limit exceeded"}`))
				return
			}
			response := payload
			if h.OnMessage != nil {
				response, err = h.OnMessage(context.Background(), payload)
				if err != nil {
					_ = netwebsocket.Message.Send(conn, []byte(`{"error":"message handler failed"}`))
					return
				}
			}
			if err := netwebsocket.Message.Send(conn, response); err != nil {
				return
			}
		}
	})
	websocketHandler.ServeHTTP(w, req)
}
