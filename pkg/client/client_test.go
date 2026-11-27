package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientCheckParses429Decision(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/v1/check" || r.Method != http.MethodPost {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Fatalf("missing authorization header")
		}
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader(`{"allowed":false,"remaining":0,"limit":1,"reset_at_unix":10,"retry_after_ms":1000}`)), Header: make(http.Header)}, nil
	})
	client, err := New("http://limiter", "secret", &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	decision, err := client.Check(context.Background(), CheckRequest{ClientID: "u", Endpoint: "/x"})
	if err != nil || decision.Allowed || decision.RetryAfterMS != 1000 {
		t.Fatalf("Check() = %+v, %v", decision, err)
	}
}

func TestHTTPMiddlewareBlocksRejectedRequest(t *testing.T) {
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader(`{"allowed":false,"remaining":0,"limit":1,"retry_after_ms":1000}`)), Header: make(http.Header)}, nil
	})
	client, _ := New("http://limiter", "", &http.Client{Transport: transport})
	nextCalled := false
	handler := HTTPMiddleware(client, func(*http.Request) (string, string) { return "u", "/x" })(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { nextCalled = true }))
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusTooManyRequests || nextCalled || response.Header().Get("Retry-After") != "1" {
		t.Fatalf("status=%d nextCalled=%v headers=%v", response.Code, nextCalled, response.Header())
	}
}
