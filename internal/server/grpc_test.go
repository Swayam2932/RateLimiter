package server

import (
	"context"
	"net"
	"reflect"
	"testing"

	v1 "github.com/example/distributed-rate-limiter/api/ratelimiter/v1"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestProtoRulePreservesLeakyBucketAndEndpointCosts(t *testing.T) {
	original := config.Rule{
		ID: "priced", Name: "Priced endpoints", Endpoint: "*", Algorithm: "LEAKY_BUCKET",
		Limit: 100, WindowSeconds: 60, BurstCapacity: 100, RefillRate: 2,
		EndpointCosts: map[string]int64{"/search": 1, "/export": 10}, Enabled: true,
	}
	roundTrip := fromProtoRule(toProtoRule(original))
	if roundTrip.Algorithm != original.Algorithm || !reflect.DeepEqual(roundTrip.EndpointCosts, original.EndpointCosts) {
		t.Fatalf("rule round-trip = %+v", roundTrip)
	}
}

func TestGRPCCheckBatch(t *testing.T) {
	limiter, err := engine.New(memory.New(), []config.Rule{{ID: "tiny", Name: "Tiny", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	service := NewGRPCService(limiter, nil)
	first, err := service.CheckRateLimit(context.Background(), &v1.CheckRateLimitRequest{ClientId: "u", Endpoint: "/api"})
	if err != nil || !first.GetAllowed() || first.GetRemaining() != 0 {
		t.Fatalf("CheckRateLimit() = %+v, %v", first, err)
	}
	batch, err := service.CheckRateLimitBatch(context.Background(), &v1.CheckRateLimitBatchRequest{Requests: []*v1.CheckRateLimitRequest{
		{ClientId: "v", Endpoint: "/api"}, {ClientId: "w", Endpoint: "/api"},
	}})
	if err != nil || len(batch.GetResults()) != 2 {
		t.Fatalf("CheckRateLimitBatch() = %+v, %v", batch, err)
	}
}

func TestGRPCWireRoundTrip(t *testing.T) {
	limiter, err := engine.New(memory.New(), []config.Rule{{ID: "tiny", Name: "Tiny", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	RegisterRateLimiterGRPC(grpcServer, limiter, nil)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	ctx := context.Background()
	connection, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return listener.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	response, err := v1.NewRateLimiterServiceClient(connection).CheckRateLimit(ctx, &v1.CheckRateLimitRequest{ClientId: "wire", Endpoint: "/x"})
	if err != nil || !response.GetAllowed() || response.GetRemaining() != 0 {
		t.Fatalf("wire CheckRateLimit() = %+v, %v", response, err)
	}
}

func TestAdminAuthInterceptorProtectsAdminAndAllowsChecks(t *testing.T) {
	interceptor := AdminAuthInterceptor("secret")
	called := false
	handler := func(context.Context, any) (any, error) { called = true; return "ok", nil }
	_, err := interceptor(context.Background(), struct{}{}, &grpc.UnaryServerInfo{FullMethod: "/ratelimiter.v1.RateLimiterService/ListRules"}, handler)
	if status.Code(err) != codes.Unauthenticated || called {
		t.Fatalf("admin RPC without token: err=%v called=%v", err, called)
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer secret"))
	if _, err := interceptor(ctx, struct{}{}, &grpc.UnaryServerInfo{FullMethod: "/ratelimiter.v1.RateLimiterService/ListRules"}, handler); err != nil || !called {
		t.Fatalf("admin RPC with token: err=%v called=%v", err, called)
	}
	called = false
	if _, err := interceptor(context.Background(), struct{}{}, &grpc.UnaryServerInfo{FullMethod: "/ratelimiter.v1.RateLimiterService/CheckRateLimit"}, handler); err != nil || !called {
		t.Fatalf("check RPC should be public: err=%v called=%v", err, called)
	}
}
