package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/example/distributed-rate-limiter/internal/admin"
	"github.com/example/distributed-rate-limiter/internal/cache"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/configstore/postgres"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/metrics"
	"github.com/example/distributed-rate-limiter/internal/server"
	"github.com/example/distributed-rate-limiter/internal/storage"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
	redisstorage "github.com/example/distributed-rate-limiter/internal/storage/redis"
	"github.com/example/distributed-rate-limiter/internal/telemetry"
	redisv9 "github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	configPath := flag.String("config", "configs/rules.yaml", "path to the rate limit rules YAML file")
	httpAddr := flag.String("addr", ":8080", "HTTP listen address")
	grpcAddr := flag.String("grpc-addr", ":9090", "gRPC listen address")
	backend := flag.String("storage", "memory", "state backend: memory or redis")
	rulesStore := flag.String("rules-store", "yaml", "rule store: yaml or postgres")
	shardID := flag.Int("shard-id", envInt("SHARD_ID", 0), "this instance's stable quota shard ID")
	l1DenialTTL := flag.Duration("l1-denial-ttl", 250*time.Millisecond, "process-local denied decision cache TTL (0 disables)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	shutdownTracing, err := telemetry.InitTracing(ctx, "distributed-rate-limiter", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(shutdownCtx); err != nil {
			log.Printf("shutdown tracing: %v", err)
		}
	}()
	observability := metrics.New()

	var initialRules []config.Rule
	if *rulesStore == "yaml" || *rulesStore == "postgres" {
		rules, err := config.LoadRules(*configPath)
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}
		initialRules = rules
	} else {
		return fmt.Errorf("unsupported rules store %q (use yaml or postgres)", *rulesStore)
	}

	var adapter storage.Adapter = memory.New()
	var redisAdapter *redisstorage.Adapter
	if *backend == "redis" {
		redisAddrs := strings.Split(envOr("REDIS_ADDR", "127.0.0.1:6379"), ",")
		client := redisv9.NewUniversalClient(&redisv9.UniversalOptions{
			Addrs: redisAddrs, PoolSize: envInt("REDIS_POOL_SIZE", 20),
			Password:    os.Getenv("REDIS_PASSWORD"),
			DialTimeout: 2 * time.Second, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond,
		})
		redisAdapter, err = redisstorage.NewWithCircuitBreaker(ctx, client,
			envInt("REDIS_BREAKER_THRESHOLD", 5), envDuration("REDIS_BREAKER_RECOVERY", 30*time.Second))
		if err != nil {
			_ = client.Close()
			return fmt.Errorf("connect Redis: %w", err)
		}
		defer redisAdapter.Close()
		adapter = redisAdapter
	} else if *backend != "memory" {
		return fmt.Errorf("unsupported storage backend %q (use memory or redis)", *backend)
	}
	limiter, err := engine.NewWithShardID(adapter, initialRules, *shardID)
	if err != nil {
		return fmt.Errorf("create limiter: %w", err)
	}
	limiter.SetDenialCache(cache.NewDenialCache(*l1DenialTTL, 10000))
	limiter.SetMetrics(observability)
	if redisAdapter != nil {
		observability.SetCircuitState("redis", redisAdapter.CircuitState())
		initialPool := redisAdapter.PoolStats()
		observability.SetRedisPoolActiveConnections(int(initialPool.TotalConns - initialPool.IdleConns))
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					observability.SetCircuitState("redis", redisAdapter.CircuitState())
					pool := redisAdapter.PoolStats()
					observability.SetRedisPoolActiveConnections(int(pool.TotalConns - pool.IdleConns))
				}
			}
		}()
	}

	var manager *admin.Manager
	var ruleStore *postgres.Store
	adminKey := os.Getenv("ADMIN_API_KEY")
	if *rulesStore == "postgres" {
		if adminKey == "" {
			return fmt.Errorf("ADMIN_API_KEY must be set when PostgreSQL rule management is enabled")
		}
		databaseURL := envOr("DATABASE_URL", "postgres://ratelimiter:dev-password@127.0.0.1:5433/ratelimiter?sslmode=disable")
		ruleStore, err = postgres.Open(ctx, databaseURL)
		if err != nil {
			return fmt.Errorf("open PostgreSQL rule store: %w", err)
		}
		defer ruleStore.Close()
		storedRules, err := ruleStore.List(ctx)
		if err != nil {
			return fmt.Errorf("load stored rules: %w", err)
		}
		if len(storedRules) == 0 {
			for _, rule := range initialRules {
				if err := ruleStore.Save(ctx, rule); err != nil {
					return fmt.Errorf("seed rule %s: %w", rule.ID, err)
				}
			}
		}
		manager, err = admin.NewManager(ruleStore, limiter)
		if err != nil {
			return err
		}
		if err := manager.Reload(ctx); err != nil {
			return fmt.Errorf("load database rules: %w", err)
		}
		go manager.RunHotReload(ctx, 5*time.Second, func(err error) { log.Printf("reload rules: %v", err) })
	}

	var adminHandler *admin.Handler
	if manager != nil {
		adminHandler = admin.NewHandler(manager, adminKey)
	}
	httpServer := &http.Server{
		Addr: *httpAddr, Handler: server.NewHTTPHandlerWithObservability(limiter, adminHandler, observability),
		ReadHeaderTimeout: 5 * time.Second,
	}
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(server.AdminAuthInterceptor(adminKey)))
	server.RegisterRateLimiterGRPC(grpcServer, limiter, manager)
	listener, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return fmt.Errorf("listen on gRPC %s: %w", *grpcAddr, err)
	}
	grpcErr := make(chan error, 1)
	go func() { grpcErr <- grpcServer.Serve(listener) }()

	httpErr := make(chan error, 1)
	go func() { httpErr <- httpServer.ListenAndServe() }()
	log.Printf("HTTP listening on %s; gRPC listening on %s", *httpAddr, *grpcAddr)
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		grpcServer.GracefulStop()
		return httpServer.Shutdown(shutdownCtx)
	case err := <-httpErr:
		grpcServer.GracefulStop()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("HTTP server: %w", err)
	case err := <-grpcErr:
		_ = httpServer.Close()
		return fmt.Errorf("gRPC server: %w", err)
	}
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	if value := os.Getenv(name); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil {
			return parsed
		}
	}
	return fallback
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if value := os.Getenv(name); value != "" {
		if parsed, err := time.ParseDuration(value); err == nil {
			return parsed
		}
	}
	return fallback
}
