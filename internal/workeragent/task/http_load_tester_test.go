package task

import (
	"context"
	"encoding/json"
	"errors"
	"forge/internal/workeragent/config"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func newTestHTTPLoadTester(client *http.Client, maxBodySize int) *HTTPLoadTester {
	if client == nil {
		client = http.DefaultClient
	}

	return &HTTPLoadTester{
		client: newHTTPLoadTesterHTTPClient(client, 500),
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

	if !result.requestsWritten {
		t.Error("requestsWritten = false, want true")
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

func TestHTTPLoadTester_CollectResults(t *testing.T) {
	tester := newTestHTTPLoadTester(nil, 1024)

	start := time.Now()

	requestResults := []RequestResult{
		{
			sent:            true,
			startedAt:       start,
			finishedAt:      start.Add(25 * time.Millisecond),
			statusCode:      http.StatusOK,
			requestsWritten: true,
			schedulerLag:    10 * time.Millisecond,
		},
		{
			sent:                 true,
			startedAt:            start,
			finishedAt:           start.Add(50 * time.Millisecond),
			err:                  errors.New("connection refused"),
			transportErrorType:   "connection_refused",
			transportErrorSample: "connection_refused: connection refused",
			requestsWritten:      true,
			schedulerLag:         30 * time.Millisecond,
		},
		{
			sent:         false,
			schedulerLag: 40 * time.Millisecond,
		},
		{
			sent:             true,
			startedAt:        start,
			finishedAt:       start.Add(75 * time.Millisecond),
			responseTooLarge: true,
			statusCode:       http.StatusRequestEntityTooLarge,
			requestsWritten:  true,
			schedulerLag:     20 * time.Millisecond,
		},
		{
			schedulerDropped: true,
			schedulerLag:     150 * time.Millisecond,
		},
		{
			schedulerDropped: true,
			schedulerLag:     200 * time.Millisecond,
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

	if result.SchedulerDropped != 2 {
		t.Errorf("scheduler dropped = %d, want 2", result.SchedulerDropped)
	}

	if result.ResponseTooLarge != 1 {
		t.Errorf("response too large = %d, want 1", result.ResponseTooLarge)
	}

	if result.LatencyTotalMs != 150 {
		t.Errorf("total latency = %f, want 150", result.LatencyTotalMs)
	}

	if result.AvgLatencyMs != 50 {
		t.Errorf("average latency = %f, want 50", result.AvgLatencyMs)
	}

	if result.RequestsWritten != 3 {
		t.Errorf("requests written = %d, want 3", result.RequestsWritten)
	}

	if result.HTTPStatusCodes["200"] != 1 || result.HTTPStatusCodes["413"] != 1 {
		t.Errorf("HTTP status codes = %v, want 200:1 and 413:1", result.HTTPStatusCodes)
	}

	if result.TransportErrorTypes["connection_refused"] != 1 {
		t.Errorf("transport error types = %v, want connection_refused:1", result.TransportErrorTypes)
	}

	if len(result.TransportErrorSamples) != 1 {
		t.Errorf("transport error samples = %v, want 1 sample", result.TransportErrorSamples)
	}

	if result.ActualRPS != 1.5 {
		t.Errorf("actual RPS = %f, want 1.5", result.ActualRPS)
	}

	if result.ActualDurationMs != 0 {
		t.Errorf("actual duration = %f, want 0 before HandleTask sets it", result.ActualDurationMs)
	}

	if result.SchedulerTotalLagMs != 450 {
		t.Errorf("scheduler total lag = %f, want 450", result.SchedulerTotalLagMs)
	}

	if result.AvgSchedulerLagMs != 45 {
		t.Errorf("average scheduler lag = %f, want 45", result.AvgSchedulerLagMs)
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

	if loadResult.HTTPStatusCodes["500"] != targetRPS*duration {
		t.Errorf("HTTP status codes = %v, want 500:%d", loadResult.HTTPStatusCodes, targetRPS*duration)
	}

	if loadResult.RequestsWritten != targetRPS*duration {
		t.Errorf("requests written = %d, want %d", loadResult.RequestsWritten, targetRPS*duration)
	}

	if loadResult.ActualDurationMs <= 0 {
		t.Errorf("actual duration = %f, want positive", loadResult.ActualDurationMs)
	}

	if loadResult.Dropped != 0 {
		t.Errorf("dropped = %d, want 0", loadResult.Dropped)
	}

	if loadResult.SchedulerDropped != 0 {
		t.Errorf("scheduler dropped = %d, want 0", loadResult.SchedulerDropped)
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

	if loadResult.SchedulerDropped != 0 {
		t.Errorf("scheduler dropped = %d, want 0", loadResult.SchedulerDropped)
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

func TestHTTPLoadTester_HandleTask_DrainTimeoutCancelsActiveRequests(t *testing.T) {
	requestCanceled := make(chan struct{}, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		requestCanceled <- struct{}{}
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)

	payload := newTestPayload(server.URL, 1, 1, 1, 5)
	payload.DrainTimeoutSeconds = ptr(1)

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

	if result.Error != nil {
		t.Fatalf("service error = %+v, want nil", result.Error)
	}

	select {
	case <-requestCanceled:
	case <-time.After(time.Second):
		t.Fatal("HTTP request was not canceled after drain timeout")
	}

	loadResult, ok := result.Result.(HTTPLoadTesterResult)
	if !ok {
		t.Fatalf("result type = %T, want HTTPLoadTesterResult", result.Result)
	}

	if loadResult.TotalSent != 1 {
		t.Errorf("total sent = %d, want 1", loadResult.TotalSent)
	}

	if loadResult.TransportErrors != 1 {
		t.Errorf("transport errors = %d, want 1", loadResult.TransportErrors)
	}

	if loadResult.Completed != 0 {
		t.Errorf("completed = %d, want 0", loadResult.Completed)
	}
}

func TestHTTPLoadTester_HandleTask_DrainsCompletedRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(1100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	tester := newTestHTTPLoadTester(server.Client(), 1024)

	payload := newTestPayload(server.URL, 1, 1, 1, 5)
	payload.DrainTimeoutSeconds = ptr(2)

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

	if result.Error != nil {
		t.Fatalf("service error = %+v, want nil", result.Error)
	}

	loadResult, ok := result.Result.(HTTPLoadTesterResult)
	if !ok {
		t.Fatalf("result type = %T, want HTTPLoadTesterResult", result.Result)
	}

	if loadResult.TotalSent != 1 {
		t.Errorf("total sent = %d, want 1", loadResult.TotalSent)
	}

	if loadResult.Completed != 1 {
		t.Errorf("completed = %d, want 1", loadResult.Completed)
	}

	if loadResult.TransportErrors != 0 {
		t.Errorf("transport errors = %d, want 0", loadResult.TransportErrors)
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

func TestClassifyTransportError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "timeout", err: context.DeadlineExceeded, want: "timeout"},
		{name: "canceled", err: context.Canceled, want: "canceled"},
		{name: "connection refused", err: syscall.ECONNREFUSED, want: "connection_refused"},
		{name: "connection reset", err: syscall.ECONNRESET, want: "connection_reset"},
		{name: "host unreachable", err: syscall.EHOSTUNREACH, want: "host_unreachable"},
		{name: "network unreachable", err: syscall.ENETUNREACH, want: "network_unreachable"},
		{name: "address unavailable", err: syscall.EADDRNOTAVAIL, want: "address_unavailable"},
		{name: "other", err: errors.New("unexpected"), want: "other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyTransportError(tt.err); got != tt.want {
				t.Errorf("classifyTransportError() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestClassifyTransportError_DNS(t *testing.T) {
	err := &net.DNSError{Err: "no such host", Name: "example.invalid"}

	if got := classifyTransportError(err); got != "dns" {
		t.Errorf("classifyTransportError() = %q, want dns", got)
	}
}

func TestFormatTransportErrorSample_RedactsURL(t *testing.T) {
	rawURL := "https://user:password@example.com/path?token=secret"
	err := &url.Error{Op: "Get", URL: rawURL, Err: syscall.ECONNREFUSED}

	got := formatTransportErrorSample(err, "connection_refused", rawURL)

	if strings.Contains(got, "password") || strings.Contains(got, "secret") || strings.Contains(got, "user:") {
		t.Errorf("sample contains sensitive URL data: %q", got)
	}

	if !strings.Contains(got, "connection_refused") {
		t.Errorf("sample = %q, want category", got)
	}
}

func TestHTTPLoadTester_CollectResults_LimitsTransportErrorSamples(t *testing.T) {
	tester := newTestHTTPLoadTester(nil, 1024)

	results := make([]RequestResult, 7)
	for i := range results {
		results[i] = RequestResult{
			sent:                 true,
			err:                  errors.New("connection refused"),
			transportErrorType:   "connection_refused",
			transportErrorSample: "connection_refused: connection refused",
		}
	}

	result := aggregateRequestResults(tester, 7, 1, results)

	if len(result.TransportErrorSamples) != 5 {
		t.Errorf("transport error samples = %d, want 5", len(result.TransportErrorSamples))
	}
}

func ptr[T any](value T) *T {
	return &value
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
