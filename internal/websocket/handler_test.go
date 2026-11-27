package websocket_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/server"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
	netwebsocket "golang.org/x/net/websocket"
)

func TestWebSocketLimitsConnectionAndEachMessage(t *testing.T) {
	rules := []config.Rule{{
		ID: "ws", Name: "WebSocket", Endpoint: "*", Algorithm: "TOKEN_BUCKET",
		Limit: 1, WindowSeconds: 60, BurstCapacity: 1, RefillRate: 1, Enabled: true,
	}}
	limiter, err := engine.New(memory.New(), rules)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(server.NewHTTPHandler(limiter))
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/ws?client_id=client"
	conn, err := netwebsocket.Dial(wsURL, "", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := netwebsocket.Message.Send(conn, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	var response []byte
	if err := netwebsocket.Message.Receive(conn, &response); err != nil || string(response) != "hello" {
		t.Fatalf("echo response=%q err=%v", response, err)
	}
	if err := netwebsocket.Message.Send(conn, []byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := netwebsocket.Message.Receive(conn, &response); err != nil || !strings.Contains(string(response), "message rate limit exceeded") {
		t.Fatalf("limited response=%q err=%v", response, err)
	}
}

func TestWebSocketConnectionLimitRejectsHandshake(t *testing.T) {
	limiter, err := engine.New(memory.New(), []config.Rule{{
		ID: "ws-connect", Name: "WebSocket connect", Endpoint: "/v1/ws",
		Limit: 1, WindowSeconds: 60, BurstCapacity: 1, RefillRate: 1, Enabled: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.NewHTTPHandler(limiter))
	defer httpServer.Close()
	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/ws?client_id=client"
	first, err := netwebsocket.Dial(wsURL, "", httpServer.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := netwebsocket.Dial(wsURL, "", httpServer.URL); err == nil {
		t.Fatal("expected the second WebSocket handshake to be rejected")
	}
}
