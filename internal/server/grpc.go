package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"

	v1 "github.com/example/distributed-rate-limiter/api/ratelimiter/v1"
	"github.com/example/distributed-rate-limiter/internal/admin"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type GRPCService struct {
	v1.UnimplementedRateLimiterServiceServer
	engine *engine.Engine
	admin  *admin.Manager
}

func RegisterRateLimiterGRPC(server grpc.ServiceRegistrar, limiter *engine.Engine, manager *admin.Manager) {
	v1.RegisterRateLimiterServiceServer(server, NewGRPCService(limiter, manager))
}

func NewGRPCService(limiter *engine.Engine, manager *admin.Manager) *GRPCService {
	return &GRPCService{engine: limiter, admin: manager}
}

func AdminAuthInterceptor(apiKey string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasSuffix(info.FullMethod, "/CheckRateLimit") || strings.HasSuffix(info.FullMethod, "/CheckRateLimitBatch") {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		values := md.Get("authorization")
		provided := ""
		if len(values) > 0 && strings.HasPrefix(values[0], "Bearer ") {
			provided = strings.TrimPrefix(values[0], "Bearer ")
		}
		if apiKey == "" || len(provided) != len(apiKey) || subtle.ConstantTimeCompare([]byte(provided), []byte(apiKey)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "admin authorization required")
		}
		return handler(ctx, req)
	}
}

func (s *GRPCService) CheckRateLimit(ctx context.Context, req *v1.CheckRateLimitRequest) (*v1.CheckRateLimitResponse, error) {
	result, err := s.engine.Check(ctx, engine.Request{ClientID: req.GetClientId(), Endpoint: req.GetEndpoint(), Cost: int64(req.GetCost()), RequestID: requestID(ctx)})
	if err != nil {
		var backendErr *engine.BackendError
		if errors.As(err, &backendErr) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return grpcDecision(result), nil
}

func (s *GRPCService) CheckRateLimitBatch(ctx context.Context, req *v1.CheckRateLimitBatchRequest) (*v1.CheckRateLimitBatchResponse, error) {
	if len(req.GetRequests()) == 0 || len(req.GetRequests()) > 1000 {
		return nil, status.Error(codes.InvalidArgument, "batch must contain between 1 and 1000 requests")
	}
	checks := make([]engine.Request, 0, len(req.GetRequests()))
	for _, item := range req.GetRequests() {
		checks = append(checks, engine.Request{ClientID: item.GetClientId(), Endpoint: item.GetEndpoint(), Cost: int64(item.GetCost()), RequestID: requestID(ctx)})
	}
	results, err := s.engine.CheckBatch(ctx, checks)
	if err != nil {
		var backendErr *engine.BackendError
		if errors.As(err, &backendErr) {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	response := &v1.CheckRateLimitBatchResponse{Results: make([]*v1.CheckRateLimitResponse, 0, len(results))}
	for _, result := range results {
		response.Results = append(response.Results, grpcDecision(result))
	}
	return response, nil
}

func requestID(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("x-request-id")
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (s *GRPCService) CreateRule(ctx context.Context, req *v1.Rule) (*v1.Rule, error) {
	manager, err := s.manager()
	if err != nil {
		return nil, err
	}
	rule, err := manager.Create(ctx, fromProtoRule(req))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return toProtoRule(rule), nil
}

func (s *GRPCService) UpdateRule(ctx context.Context, req *v1.Rule) (*v1.Rule, error) {
	manager, err := s.manager()
	if err != nil {
		return nil, err
	}
	rule, err := manager.Update(ctx, req.GetId(), fromProtoRule(req))
	if err != nil {
		code := codes.InvalidArgument
		if strings.Contains(err.Error(), "not found") {
			code = codes.NotFound
		}
		return nil, status.Error(code, err.Error())
	}
	return toProtoRule(rule), nil
}

func (s *GRPCService) DeleteRule(ctx context.Context, req *v1.DeleteRuleRequest) (*emptypb.Empty, error) {
	manager, err := s.manager()
	if err != nil {
		return nil, err
	}
	deleted, err := manager.Delete(ctx, req.GetId())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !deleted {
		return nil, status.Error(codes.NotFound, "rule not found")
	}
	return &emptypb.Empty{}, nil
}

func (s *GRPCService) ListRules(ctx context.Context, _ *emptypb.Empty) (*v1.ListRulesResponse, error) {
	manager, err := s.manager()
	if err != nil {
		return nil, err
	}
	rules, err := manager.List(ctx)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	response := &v1.ListRulesResponse{Rules: make([]*v1.Rule, 0, len(rules))}
	for _, rule := range rules {
		response.Rules = append(response.Rules, toProtoRule(rule))
	}
	return response, nil
}

func (s *GRPCService) GetUsage(_ context.Context, req *v1.GetUsageRequest) (*v1.GetUsageResponse, error) {
	manager, err := s.manager()
	if err != nil {
		return nil, err
	}
	usage := manager.Usage(req.GetClientId())
	response := &v1.GetUsageResponse{Usage: make([]*v1.Usage, 0, len(usage))}
	for _, item := range usage {
		response.Usage = append(response.Usage, &v1.Usage{
			ClientId: item.ClientID, Endpoint: item.Endpoint, RuleId: item.RuleID,
			LastAllowed: item.Allowed, Remaining: item.Remaining, Limit: item.Limit,
			ResetAtUnix: item.ResetAt.Unix(), LastCheckedUnix: item.LastChecked.Unix(),
		})
	}
	return response, nil
}

func (s *GRPCService) manager() (*admin.Manager, error) {
	if s.admin == nil {
		return nil, status.Error(codes.Unavailable, "PostgreSQL rule store is not configured")
	}
	return s.admin, nil
}

func grpcDecision(result engine.Result) *v1.CheckRateLimitResponse {
	return &v1.CheckRateLimitResponse{
		Allowed: result.Allowed, Remaining: result.Remaining, Limit: result.Limit,
		ResetAtUnix: result.ResetAt.Unix(), RetryAfterMs: result.RetryAfter.Milliseconds(),
		RuleId: result.RuleID, AlgorithmUsed: result.Algorithm,
		Degraded: result.Degraded,
	}
}

func fromProtoRule(rule *v1.Rule) config.Rule {
	return config.Rule{
		ID: rule.GetId(), Name: rule.GetName(), KeyType: rule.GetKeyType(), Endpoint: rule.GetEndpoint(),
		Algorithm: rule.GetAlgorithm(), Limit: rule.GetLimit(), WindowSeconds: rule.GetWindowSeconds(),
		FailureStrategy: rule.GetFailureStrategy(),
		EndpointCosts:   rule.GetEndpointCosts(),
		BurstCapacity:   rule.GetBurstCapacity(), RefillRate: rule.GetRefillRate(),
		Priority: int(rule.GetPriority()), Enabled: rule.GetEnabled(),
		ShardCount: int(rule.GetShardCount()),
	}
}

func toProtoRule(rule config.Rule) *v1.Rule {
	return &v1.Rule{
		Id: rule.ID, Name: rule.Name, KeyType: rule.KeyType, Endpoint: rule.Endpoint,
		Algorithm: rule.Algorithm, Limit: rule.Limit, WindowSeconds: rule.WindowSeconds,
		FailureStrategy: rule.FailureStrategy,
		EndpointCosts:   rule.EndpointCosts,
		BurstCapacity:   rule.BurstCapacity, RefillRate: rule.RefillRate,
		Priority: int32(rule.Priority), Enabled: rule.Enabled,
		ShardCount: int32(rule.ShardCount),
	}
}
