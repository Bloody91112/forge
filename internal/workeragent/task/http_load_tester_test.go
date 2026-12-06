package task

import (
	"context"
	"encoding/json"
	"errors"
	"forge/internal/workeragent/config"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newTestHTTPLoadTester(client *http.Client, maxBodySize int) *HTTPLoadTester {
	if client == nil {
		client = http.DefaultClient
	}

	return &HTTPLoadTester{
		client: client,
		config: config.HTTPTesterConfig{
			MaxRps:      500,
			MaxDuration: 300,
			MaxInFlight: 500,
			MaxBodySize: maxBodySize,
		},
	}
}

func newTestPayload(
	url string,
	targetRPS int,
	durationSeconds int,
	maxInFlight int,
	requestTimeoutSeconds int,
) HTTPLoadTesterPayload {
	return HTTPLoadTesterPayload{
		URL:                   url,
		Method:                http.MethodGet,
		TargetRPS:             targetRPS,
		DurationSeconds:       durationSeconds,
		MaxInFlight:           &maxInFlight,
		RequestTimeoutSeconds: &requestTimeoutSeconds,
	}
}

func newTestTask(
	t *testing.T,
	url string,
	targetRPS int,
	durationSeconds int,
) Task {
	t.Helper()

	payload := HTTPLoadTesterPayload{
		URL:             url,
		Method:          http.MethodGet,
		TargetRPS:       targetRPS,
		DurationSeconds: durationSeconds,
	}

	rawPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	return Task{Payload: rawPayload}
}

func runMakeOneSecondLoad(
	tester *HTTPLoadTester,
	ctx context.Context,
	payload HTTPLoadTesterPayload,
	semaphore chan struct{},
) []RequestResult {
	requestsCh := make(chan RequestResult, payload.TargetRPS)

	tester.makeOneSecondLoad(ctx, payload, semaphore, requestsCh)
	close(requestsCh)

	var results []RequestResult

	for result := range requestsCh {
		results = append(results, result)
	}

	return results
}

func aggregateRequestResults(
	tester *HTTPLoadTester,
	targetRPS int,
	durationSeconds int,
	results []RequestResult,
) HTTPLoadTesterResult {
	requestsCh := make(chan RequestResult, len(results))

	for _, result := range results {
		requestsCh <- result
	}

	close(requestsCh)

	return tester.collectResults(targetRPS, durationSeconds, requestsCh)
}

func TestIsValidHTTPURL(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want bool
	}{
		{name: "http", url: "http://example.com", want: true},
		{name: "https", url: "https://example.com/path", want: true},
		{name: "http with port", url: "http://localhost:8080", want: true},
		{name: "ftp", url: "ftp://example.com", want: false},
		{name: "missing scheme", url: "example.com", want: false},
		{name: "missing host", url: "http:///path", want: false},
		{name: "relative path", url: "/api/v1/test", want: false},
		{name: "empty", url: "", want: false},
		{name: "malformed", url: "http://%zz", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isValidHTTPURL(tt.url); got != tt.want {
				t.Errorf("isValidHTTPURL(%q) = %v, want %v", tt.url, got, tt.want)
			}
		})
	}
}

func TestHTTPLoadTester_ValidateTaskPayload(t *testing.T) {
	tester := newTestHTTPLoadTester(nil, 10)

	tests := []struct {
		name        string
		payload     string
		wantErrText string
		check       func(t *testing.T, got HTTPLoadTesterPayload)
	}{
		{
			name: "valid payload with defaults",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5
			}`,
			check: func(t *testing.T, got HTTPLoadTesterPayload) {
				t.Helper()

				if got.Method != http.MethodGet {
					t.Errorf("method = %q, want GET", got.Method)
				}

				if got.Headers == nil || len(*got.Headers) != 0 {
					t.Errorf("headers = %v, want empty map", got.Headers)
				}

				if got.MaxInFlight == nil || *got.MaxInFlight != DefaultMaxInFlight {
					t.Errorf("max_in_flight = %v, want %d", got.MaxInFlight, DefaultMaxInFlight)
				}

				if got.RequestTimeoutSeconds == nil ||
					*got.RequestTimeoutSeconds != DefaultRequestTimeoutSeconds {
					t.Errorf(
						"request_timeout_seconds = %v, want %d",
						got.RequestTimeoutSeconds,
						DefaultRequestTimeoutSeconds,
					)
				}

				if got.DrainTimeoutSeconds == nil ||
					*got.DrainTimeoutSeconds != DefaultDrainTimeoutSeconds {
					t.Errorf(
						"drain_timeout_seconds = %v, want %d",
						got.DrainTimeoutSeconds,
						DefaultDrainTimeoutSeconds,
					)
				}
			},
		},
		{
			name: "method is normalized",
			payload: `{
				"url":"https://example.com",
				"method":" post ",
				"target_rps":10,
				"duration_seconds":5
			}`,
			check: func(t *testing.T, got HTTPLoadTesterPayload) {
				if got.Method != http.MethodPost {
					t.Errorf("method = %q, want POST", got.Method)
				}
			},
		},
		{
			name: "optional fields",
			payload: `{
				"url":"https://example.com",
				"method":"POST",
				"target_rps":10,
				"duration_seconds":5,
				"headers":{"Content-Type":"application/json"},
				"body":"{}",
				"max_in_flight":20,
				"request_timeout_seconds":15,
				"drain_timeout_seconds":20
			}`,
			check: func(t *testing.T, got HTTPLoadTesterPayload) {
				if *got.MaxInFlight != 20 {
					t.Errorf("max_in_flight = %d, want 20", *got.MaxInFlight)
				}

				if *got.RequestTimeoutSeconds != 15 {
					t.Errorf("request_timeout_seconds = %d, want 15", *got.RequestTimeoutSeconds)
				}

				if *got.DrainTimeoutSeconds != 20 {
					t.Errorf("drain_timeout_seconds = %d, want 20", *got.DrainTimeoutSeconds)
				}
			},
		},
		{
			name:        "invalid JSON",
			payload:     `{"url":`,
			wantErrText: "invalid payload",
		},
		{
			name: "invalid URL",
			payload: `{
				"url":"ftp://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5
			}`,
			wantErrText: "url is not valid",
		},
		{
			name: "invalid method",
			payload: `{
				"url":"https://example.com",
				"method":"TRACE",
				"target_rps":10,
				"duration_seconds":5
			}`,
			wantErrText: "method is not valid",
		},
		{
			name: "invalid header name",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"headers":{"Bad Header":"value"}
			}`,
			wantErrText: "invalid header name",
		},
		{
			name: "invalid header value",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"headers":{"X-Test":"bad\r\nvalue"}
			}`,
			wantErrText: "invalid value for header",
		},
		{
			name: "body exceeds limit",
			payload: `{
				"url":"https://example.com",
				"method":"POST",
				"target_rps":10,
				"duration_seconds":5,
				"body":"12345678901"
			}`,
			wantErrText: "body size exceeds maximum",
		},
		{
			name: "max in flight is not positive",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"max_in_flight":0
			}`,
			wantErrText: "max_in_flight should be positive",
		},
		{
			name: "max in flight exceeds worker limit",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"max_in_flight":501
			}`,
			wantErrText: "max_in_flight is more than max",
		},
		{
			name: "request timeout is not positive",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"request_timeout_seconds":0
			}`,
			wantErrText: "request_timeout_seconds should be positive",
		},
		{
			name: "drain timeout is not positive",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":5,
				"drain_timeout_seconds":-1
			}`,
			wantErrText: "drain_timeout_seconds should be positive",
		},
		{
			name: "target RPS is not positive",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":0,
				"duration_seconds":5
			}`,
			wantErrText: "target_rps should be positive",
		},
		{
			name: "target RPS exceeds worker limit",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":501,
				"duration_seconds":5
			}`,
			wantErrText: "target_rps is more than limit",
		},
		{
			name: "duration is not positive",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":0
			}`,
			wantErrText: "duration_seconds should be positive",
		},
		{
			name: "duration exceeds worker limit",
			payload: `{
				"url":"https://example.com",
				"method":"GET",
				"target_rps":10,
				"duration_seconds":301
			}`,
			wantErrText: "duration_seconds is more than limit",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tester.validateTaskPayload(json.RawMessage(tt.payload))

			if tt.wantErrText != "" {
				if err == nil {
					t.Fatal("validateTaskPayload() error = nil, want error")
				}

				if !strings.Contains(err.Error(), tt.wantErrText) {
					t.Errorf("error = %q, want it to contain %q", err, tt.wantErrText)
				}

				return
			}

			if err != nil {
				t.Fatalf("validateTaskPayload() error = %v, want nil", err)
			}

			if tt.check != nil {
				tt.check(t, got)
			}
		})
	}
}

func TestHTTPLoadTester_MakeOneSecondLoad_HTTPResponses(t *testing.T) {
	const targetRPS = 5

	var requests atomic.Int64

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("service unavailable"))
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	payload := newTestPayload(server.URL, targetRPS, 1, targetRPS, 5)

	requestResults := runMakeOneSecondLoad(
		tester,
		context.Background(),
		payload,
		make(chan struct{}, *payload.MaxInFlight),
	)

	result := aggregateRequestResults(tester, targetRPS, 1, requestResults)

	if result.TotalSent != targetRPS {
		t.Errorf("total sent = %d, want %d", result.TotalSent, targetRPS)
	}

	if result.Completed != targetRPS {
		t.Errorf("completed = %d, want %d", result.Completed, targetRPS)
	}

	if result.TransportErrors != 0 {
		t.Errorf("transport errors = %d, want 0", result.TransportErrors)
	}

	if result.Dropped != 0 {
		t.Errorf("dropped = %d, want 0", result.Dropped)
	}

	for i, requestResult := range requestResults {
		if !requestResult.sent {
			t.Errorf("request result %d: sent = false, want true", i)
		}

		if requestResult.err != nil {
			t.Errorf("request result %d: error = %v, want nil", i, requestResult.err)
		}

		if requestResult.statusCode != http.StatusServiceUnavailable {
			t.Errorf(
				"request result %d: status code = %d, want %d",
				i,
				requestResult.statusCode,
				http.StatusServiceUnavailable,
			)
		}
	}

	if got := requests.Load(); got != targetRPS {
		t.Errorf("server received %d requests, want %d", got, targetRPS)
	}
}

func TestHTTPLoadTester_MakeOneSecondLoad_TransportErrors(t *testing.T) {
	expectedErr := errors.New("connection refused")

	tester := newTestHTTPLoadTester(
		&http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return nil, expectedErr
			}),
		},
		1024,
	)

	payload := newTestPayload("http://example.com", 3, 1, 3, 5)

	requestResults := runMakeOneSecondLoad(
		tester,
		context.Background(),
		payload,
		make(chan struct{}, *payload.MaxInFlight),
	)

	result := aggregateRequestResults(tester, 3, 1, requestResults)

	if result.TotalSent != 3 {
		t.Errorf("total sent = %d, want 3", result.TotalSent)
	}

	if result.TransportErrors != 3 {
		t.Errorf("transport errors = %d, want 3", result.TransportErrors)
	}

	if result.Completed != 0 {
		t.Errorf("completed = %d, want 0", result.Completed)
	}

	if result.Dropped != 0 {
		t.Errorf("dropped = %d, want 0", result.Dropped)
	}

	for i, requestResult := range requestResults {
		if !requestResult.sent {
			t.Errorf("request result %d: sent = false, want true", i)
		}

		if !errors.Is(requestResult.err, expectedErr) {
			t.Errorf(
				"request result %d: error = %v, want %v",
				i,
				requestResult.err,
				expectedErr,
			)
		}
	}
}

func TestHTTPLoadTester_MakeOneSecondLoad_MaxInFlight(t *testing.T) {
	const (
		targetRPS   = 5
		maxInFlight = 2
	)

	started := make(chan struct{}, targetRPS)
	release := make(chan struct{})

	var active atomic.Int64
	var maxActive atomic.Int64

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := active.Add(1)
		defer active.Add(-1)

		for {
			old := maxActive.Load()
			if current <= old || maxActive.CompareAndSwap(old, current) {
				break
			}
		}

		started <- struct{}{}
		<-release

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	releaseClosed := false
	defer func() {
		if !releaseClosed {
			close(release)
		}
	}()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	payload := newTestPayload(server.URL, targetRPS, 1, maxInFlight, 5)

	requestsCh := make(chan RequestResult, targetRPS)
	done := make(chan struct{})

	go func() {
		tester.makeOneSecondLoad(
			context.Background(),
			payload,
			make(chan struct{}, maxInFlight),
			requestsCh,
		)

		close(requestsCh)
		close(done)
	}()

	for range maxInFlight {
		select {
		case <-started:
		case <-time.After(750 * time.Millisecond):
			t.Fatal("not all available in-flight slots were used")
		}
	}

	var requestResults []RequestResult
	dropped := 0

	for dropped < targetRPS-maxInFlight {
		select {
		case rr := <-requestsCh:
			requestResults = append(requestResults, rr)

			if !rr.sent {
				dropped++
			}

		case <-time.After(750 * time.Millisecond):
			t.Fatal("not all saturated requests were dropped")
		}
	}

	releaseClosed = true
	close(release)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("makeOneSecondLoad did not return")
	}

	for rr := range requestsCh {
		requestResults = append(requestResults, rr)
	}

	result := aggregateRequestResults(tester, targetRPS, 1, requestResults)

	if got := maxActive.Load(); got > maxInFlight {
		t.Errorf("max active requests = %d, want <= %d", got, maxInFlight)
	}

	if result.TotalSent != maxInFlight {
		t.Errorf("total sent = %d, want %d", result.TotalSent, maxInFlight)
	}

	if result.Dropped != targetRPS-maxInFlight {
		t.Errorf("dropped = %d, want %d", result.Dropped, targetRPS-maxInFlight)
	}

	if result.Completed != maxInFlight {
		t.Errorf("completed = %d, want %d", result.Completed, maxInFlight)
	}

	if result.TransportErrors != 0 {
		t.Errorf("transport errors = %d, want 0", result.TransportErrors)
	}
}

func TestHTTPLoadTester_SendRequest_MethodHeadersAndBody(t *testing.T) {
	const requestBody = `{"name":"forge"}`

	var receivedMethod string
	var receivedHeader string
	var receivedBody string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedMethod = r.Method
		receivedHeader = r.Header.Get("X-Test")

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}

		receivedBody = string(body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)

	headers := map[string]string{
		"X-Test": "test-value",
	}

	payload := newTestPayload(server.URL, 1, 1, 1, 5)
	payload.Method = http.MethodPost
	payload.Headers = &headers
	payload.Body = ptr(requestBody)

	result := tester.sendRequest(context.Background(), payload)

	if result.err != nil {
		t.Fatalf("sendRequest() error = %v", result.err)
	}

	if !result.sent {
		t.Fatal("sent = false, want true")
	}

	if result.statusCode != http.StatusCreated {
		t.Errorf("status code = %d, want %d", result.statusCode, http.StatusCreated)
	}

	if receivedMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", receivedMethod)
	}

	if receivedHeader != "test-value" {
		t.Errorf("X-Test = %q, want test-value", receivedHeader)
	}

	if receivedBody != requestBody {
		t.Errorf("body = %q, want %q", receivedBody, requestBody)
	}
}

func TestHTTPLoadTester_SendRequest_ResponseTooLarge(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("12345"))
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 4)
	payload := newTestPayload(server.URL, 1, 1, 1, 5)

	requestResult := tester.sendRequest(context.Background(), payload)

	if requestResult.err != nil {
		t.Fatalf("sendRequest() error = %v, want nil", requestResult.err)
	}

	if !requestResult.sent {
		t.Fatal("sent = false, want true")
	}

	if !requestResult.responseTooLarge {
		t.Fatal("responseTooLarge = false, want true")
	}

	if requestResult.statusCode != http.StatusOK {
		t.Errorf("status code = %d, want %d", requestResult.statusCode, http.StatusOK)
	}

	result := aggregateRequestResults(tester, 1, 1, []RequestResult{requestResult})

	if result.TotalSent != 1 {
		t.Errorf("total sent = %d, want 1", result.TotalSent)
	}

	if result.Completed != 1 {
		t.Errorf("completed = %d, want 1", result.Completed)
	}

	if result.ResponseTooLarge != 1 {
		t.Errorf("responseTooLarge = %d, want 1", result.ResponseTooLarge)
	}
}

func TestHTTPLoadTester_SendRequest_RequestTimeout(t *testing.T) {
	requestCanceled := make(chan struct{}, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		requestCanceled <- struct{}{}
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	payload := newTestPayload(server.URL, 1, 1, 1, 1)

	result := tester.sendRequest(context.Background(), payload)

	if !result.sent {
		t.Fatal("sent = false, want true")
	}

	if !errors.Is(result.err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want context.DeadlineExceeded", result.err)
	}

	select {
	case <-requestCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("server request context was not canceled")
	}
}

func TestHTTPLoadTester_MakeOneSecondLoad_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var transportCalls atomic.Int64

	tester := newTestHTTPLoadTester(
		&http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				transportCalls.Add(1)
				return nil, errors.New("unexpected HTTP request")
			}),
		},
		1024,
	)

	payload := newTestPayload("http://example.com", 3, 1, 3, 5)

	requestResults := runMakeOneSecondLoad(
		tester,
		ctx,
		payload,
		make(chan struct{}, *payload.MaxInFlight),
	)

	for _, rr := range requestResults {
		if rr.sent {
			t.Error("request was sent despite canceled context")
		}
	}

	if got := transportCalls.Load(); got != 0 {
		t.Errorf("transport calls = %d, want 0", got)
	}
}

func TestHTTPLoadTester_CollectResults(t *testing.T) {
	tester := newTestHTTPLoadTester(nil, 1024)

	start := time.Now()

	requestResults := []RequestResult{
		{
			sent:       true,
			startedAt:  start,
			finishedAt: start.Add(25 * time.Millisecond),
		},
		{
			sent: true,
			err:  errors.New("connection refused"),
		},
		{
			sent: false,
		},
		{
			sent:             true,
			startedAt:        start,
			finishedAt:       start.Add(75 * time.Millisecond),
			responseTooLarge: true,
		},
	}

	result := aggregateRequestResults(tester, 5, 2, requestResults)

	if result.TargetRPS != 5 {
		t.Errorf("target RPS = %d, want 5", result.TargetRPS)
	}

	if result.DurationSeconds != 2 {
		t.Errorf("duration = %d, want 2", result.DurationSeconds)
	}

	if result.TotalSent != 3 {
		t.Errorf("total sent = %d, want 3", result.TotalSent)
	}

	if result.Completed != 2 {
		t.Errorf("completed = %d, want 2", result.Completed)
	}

	if result.TransportErrors != 1 {
		t.Errorf("transport errors = %d, want 1", result.TransportErrors)
	}

	if result.Dropped != 1 {
		t.Errorf("dropped = %d, want 1", result.Dropped)
	}

	if result.ResponseTooLarge != 1 {
		t.Errorf("response too large = %d, want 1", result.ResponseTooLarge)
	}

	if result.LatencyTotalMs != 100 {
		t.Errorf("total latency = %f, want 100", result.LatencyTotalMs)
	}

	if result.AvgLatencyMs != 50 {
		t.Errorf("average latency = %f, want 50", result.AvgLatencyMs)
	}

	if result.ActualRPS != 1.5 {
		t.Errorf("actual RPS = %f, want 1.5", result.ActualRPS)
	}
}

func TestHTTPLoadTester_HandleTask_HTTPResponses(t *testing.T) {
	const (
		targetRPS = 4
		duration  = 1
	)

	var requests atomic.Int64

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	task := newTestTask(t, server.URL, targetRPS, duration)

	result, err := tester.HandleTask(context.Background(), task)
	if err != nil {
		t.Fatalf("HandleTask() error = %v, want nil", err)
	}

	if result.Error != nil {
		t.Fatalf("HandleTask() returned service error: %+v", result.Error)
	}

	loadResult, ok := result.Result.(HTTPLoadTesterResult)
	if !ok {
		t.Fatalf("result type = %T, want HTTPLoadTesterResult", result.Result)
	}

	if loadResult.TargetRPS != targetRPS {
		t.Errorf("target RPS = %d, want %d", loadResult.TargetRPS, targetRPS)
	}

	if loadResult.DurationSeconds != duration {
		t.Errorf("duration = %d, want %d", loadResult.DurationSeconds, duration)
	}

	if loadResult.TotalSent != targetRPS*duration {
		t.Errorf("total sent = %d, want %d", loadResult.TotalSent, targetRPS*duration)
	}

	if loadResult.Completed != targetRPS*duration {
		t.Errorf("completed = %d, want %d", loadResult.Completed, targetRPS*duration)
	}

	if loadResult.TransportErrors != 0 {
		t.Errorf("transport errors = %d, want 0", loadResult.TransportErrors)
	}

	if loadResult.Dropped != 0 {
		t.Errorf("dropped = %d, want 0", loadResult.Dropped)
	}

	if got := requests.Load(); got != int64(targetRPS*duration) {
		t.Errorf("server received %d requests, want %d", got, targetRPS*duration)
	}
}

func TestHTTPLoadTester_HandleTask_MaxInFlight(t *testing.T) {
	const (
		targetRPS             = 4
		durationSeconds       = 1
		maxInFlight           = 1
		requestTimeoutSeconds = 3
	)

	requestStarted := make(chan struct{}, 1)
	var transportCalls atomic.Int64

	tester := newTestHTTPLoadTester(
		&http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				if transportCalls.Add(1) > 1 {
					return nil, errors.New("unexpected additional HTTP request")
				}

				close(requestStarted)

				// Удерживаем единственный in-flight слот до request timeout.
				<-r.Context().Done()

				return nil, r.Context().Err()
			}),
		},
		1024,
	)

	payload := HTTPLoadTesterPayload{
		URL:                   "http://example.com",
		Method:                http.MethodGet,
		TargetRPS:             targetRPS,
		DurationSeconds:       durationSeconds,
		MaxInFlight:           ptr(maxInFlight),
		RequestTimeoutSeconds: ptr(requestTimeoutSeconds),
	}

	rawPayload, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	result, err := tester.HandleTask(ctx, Task{Payload: rawPayload})
	if err != nil {
		t.Fatalf("HandleTask() error = %v, want nil", err)
	}

	select {
	case <-requestStarted:
	default:
		t.Fatal("HTTP request was not started")
	}

	if result.Error != nil {
		t.Fatalf("HandleTask() returned service error: %+v", result.Error)
	}

	loadResult, ok := result.Result.(HTTPLoadTesterResult)
	if !ok {
		t.Fatalf("result type = %T, want HTTPLoadTesterResult", result.Result)
	}

	if got := transportCalls.Load(); got != 1 {
		t.Errorf("transport calls = %d, want 1", got)
	}

	if loadResult.TotalSent != 1 {
		t.Errorf("total sent = %d, want 1", loadResult.TotalSent)
	}

	if loadResult.Dropped != targetRPS*durationSeconds-1 {
		t.Errorf(
			"dropped = %d, want %d",
			loadResult.Dropped,
			targetRPS*durationSeconds-1,
		)
	}

	if loadResult.TransportErrors != 1 {
		t.Errorf("transport errors = %d, want 1", loadResult.TransportErrors)
	}

	if loadResult.Completed != 0 {
		t.Errorf("completed = %d, want 0", loadResult.Completed)
	}
}

func TestHTTPLoadTester_HandleTask_DoesNotFollowRedirects(t *testing.T) {
	var redirectRequests atomic.Int64
	var finalRequests atomic.Int64

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			redirectRequests.Add(1)
			http.Redirect(w, r, "/final", http.StatusFound)

		case "/final":
			finalRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	task := newTestTask(t, server.URL+"/redirect", 1, 1)

	result, err := tester.HandleTask(context.Background(), task)
	if err != nil {
		t.Fatalf("HandleTask() error = %v", err)
	}

	if result.Error != nil {
		t.Fatalf("service error = %+v", result.Error)
	}

	loadResult, ok := result.Result.(HTTPLoadTesterResult)
	if !ok {
		t.Fatalf("result type = %T, want HTTPLoadTesterResult", result.Result)
	}

	if loadResult.Completed != 1 {
		t.Errorf("completed = %d, want 1", loadResult.Completed)
	}

	if got := redirectRequests.Load(); got != 1 {
		t.Errorf("redirect requests = %d, want 1", got)
	}

	if got := finalRequests.Load(); got != 0 {
		t.Errorf("final requests = %d, want 0", got)
	}
}

func TestHTTPLoadTester_HandleTask_CanceledContextCancelsActiveRequest(t *testing.T) {
	requestStarted := make(chan struct{}, 1)
	requestCanceled := make(chan struct{}, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestStarted <- struct{}{}

		<-r.Context().Done()

		requestCanceled <- struct{}{}
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tester := newTestHTTPLoadTester(server.Client(), 1024)
	task := newTestTask(t, server.URL, 1, 5)

	type handleResult struct {
		result ServiceResult
		err    error
	}

	done := make(chan handleResult, 1)

	go func() {
		result, err := tester.HandleTask(ctx, task)
		done <- handleResult{
			result: result,
			err:    err,
		}
	}()

	select {
	case <-requestStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP request was not started")
	}

	cancel()

	select {
	case <-requestCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP request was not canceled after parent context cancellation")
	}

	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) {
			t.Errorf("HandleTask() error = %v, want context.Canceled", got.err)
		}

		if got.result.Error != nil {
			t.Errorf("service error = %+v, want nil", got.result.Error)
		}

		loadResult, ok := got.result.Result.(HTTPLoadTesterResult)
		if !ok {
			t.Fatalf("result type = %T, want HTTPLoadTesterResult", got.result.Result)
		}

		if loadResult.TotalSent != 1 {
			t.Errorf("total sent = %d, want 1", loadResult.TotalSent)
		}

		if loadResult.TransportErrors != 1 {
			t.Errorf("transport errors = %d, want 1", loadResult.TransportErrors)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("HandleTask() did not return after context cancellation")
	}
}

func ptr[T any](value T) *T {
	return &value
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
