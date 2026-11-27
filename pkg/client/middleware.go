package client

import (
	"net/http"
	"strconv"
	"time"
)

type IdentityFunc func(*http.Request) (clientID, endpoint string)

func HTTPMiddleware(limiter *Client, identify IdentityFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			clientID, endpoint := identify(r)
			decision, err := limiter.Check(r.Context(), CheckRequest{ClientID: clientID, Endpoint: endpoint, Cost: 1})
			if err != nil {
				http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
				return
			}
			if decision.Limit > 0 {
				w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(decision.Limit, 10))
				w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(decision.Remaining, 10))
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(decision.ResetAtUnix, 10))
				if decision.RetryAfterMS > 0 {
					seconds := int64((time.Duration(decision.RetryAfterMS)*time.Millisecond + time.Second - 1) / time.Second)
					w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
				}
			}
			if !decision.Allowed {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
