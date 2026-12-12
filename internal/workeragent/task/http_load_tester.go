package task

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"forge/internal/workeragent/config"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/http/httpguts"
)

const (
	DefaultMaxInFlight           = 100
	DefaultRequestTimeoutSeconds = 10
	DefaultDrainTimeoutSeconds   = 10
	SchedulerMaxLag              = 100 * time.Millisecond
)

type HTTPLoadTesterPayload struct {
	URL                   string             `json:"url"`
	Method                string             `json:"method"`
	TargetRPS             int                `json:"target_rps"`
	DurationSeconds       int                `json:"duration_seconds"`
	Headers               *map[string]string `json:"headers"`
	Body                  *string            `json:"body"`
	MaxInFlight           *int               `json:"max_in_flight"`
	RequestTimeoutSeconds *int               `json:"request_timeout_seconds"`
	DrainTimeoutSeconds   *int               `json:"drain_timeout_seconds"`
}

type HTTPLoadTesterResult struct {
	TargetRPS           int     `json:"target_rps"`
	ActualRPS           float64 `json:"actual_rps"`
	TotalSent           int     `json:"total_sent"`
	Completed           int     `json:"completed"`
	TransportErrors     int     `json:"transport_errors"`
	Dropped             int     `json:"dropped"`
	SchedulerDropped    int     `json:"scheduler_dropped"`
	SchedulerTotalLagMs float64 `json:"scheduler_total_lag_ms"`
	AvgSchedulerLagMs   float64 `json:"avg_scheduler_lag_ms"`
	ResponseTooLarge    int     `json:"response_too_large"`
	LatencyTotalMs      float64 `json:"latency_total_ms"`
	AvgLatencyMs        float64 `json:"avg_latency_ms"`
	DurationSeconds     int     `json:"duration_seconds"`
}

type RequestResult struct {
	sent             bool
	startedAt        time.Time
	finishedAt       time.Time
	statusCode       int
	err              error
	responseTooLarge bool
	schedulerDropped bool
	schedulerLag     time.Duration
}

type HTTPLoadTester struct {
	client *http.Client
	config config.HTTPTesterConfig
}

func NewHTTPLoadTester(client *http.Client, config config.HTTPTesterConfig) *HTTPLoadTester {
	return &HTTPLoadTester{
		client: newHTTPLoadTesterHTTPClient(client, config.MaxInFlight),
		config: config,
	}
}

func newHTTPLoadTesterHTTPClient(client *http.Client, maxConnections int) *http.Client {
	if client == nil {
		client = &http.Client{}
	}

	if maxConnections <= 0 {
		maxConnections = DefaultMaxInFlight
	}

	configuredClient := *client

	baseTransport := configuredClient.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}

	if transport, ok := baseTransport.(*http.Transport); ok {
		configuredTransport := transport.Clone()

		configuredTransport.MaxIdleConns = maxConnections
		configuredTransport.MaxIdleConnsPerHost = maxConnections
		configuredTransport.MaxConnsPerHost = maxConnections
		configuredTransport.DisableKeepAlives = false
		configuredTransport.ForceAttemptHTTP2 = false

		protocols := new(http.Protocols)
		protocols.SetHTTP1(true)

		configuredTransport.Protocols = protocols
		configuredTransport.TLSNextProto = make(
			map[string]func(authority string, conn *tls.Conn) http.RoundTripper,
		)

		if configuredTransport.TLSClientConfig != nil {
			tlsConfig := configuredTransport.TLSClientConfig.Clone()
			tlsConfig.NextProtos = []string{"http/1.1"}
			configuredTransport.TLSClientConfig = tlsConfig
		}

		configuredClient.Transport = configuredTransport
	} else {
		configuredClient.Transport = baseTransport
	}

	configuredClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &configuredClient
}

func (t *HTTPLoadTester) HandleTask(ctx context.Context, inputTask Task) (ServiceResult, error) {
	task, validationsErrs := t.validateTaskPayload(inputTask.Payload)

	if validationsErrs != nil {
		return invalidPayloadResult(fmt.Sprintf("task payload validation failed: %v", validationsErrs)), nil
	}

	requestsCh := make(chan RequestResult, *task.MaxInFlight)
	totalResultCh := make(chan HTTPLoadTesterResult, 1)

	t.client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}

	go func() {
		totalResultCh <- t.collectResults(task.TargetRPS, task.DurationSeconds, requestsCh)
	}()

	err := t.startTest(ctx, task, requestsCh)

	close(requestsCh)

	totalResult := <-totalResultCh

	return ServiceResult{Result: totalResult}, err
}

func (t *HTTPLoadTester) startTest(ctx context.Context, task HTTPLoadTesterPayload, requestsCh chan<- RequestResult) error {
	var wg sync.WaitGroup

	startAt := time.Now()
	deadline := startAt.Add(time.Duration(task.DurationSeconds) * time.Second)
	deadlineCtx, callDeadline := context.WithDeadline(ctx, deadline)
	defer callDeadline()

	requestsCtx, callRequestsEnd := context.WithCancel(ctx)
	defer callRequestsEnd()

	semaphore := make(chan struct{}, *task.MaxInFlight)
	var err error

	timer := time.NewTimer(0)
	defer timer.Stop()

loop:
	for slotIndex := range task.TargetRPS * task.DurationSeconds {
		startOffset := time.Duration(slotIndex) * time.Second / time.Duration(task.TargetRPS)
		scheduledAt := startAt.Add(startOffset)

		if slotIndex > 0 {
			timer.Reset(time.Until(scheduledAt))
		}

		select {
		case <-timer.C:
			if deadlineCtx.Err() != nil {
				break loop
			}

			schedulerLag := time.Now().Sub(scheduledAt)

			if schedulerLag > SchedulerMaxLag {
				requestsCh <- RequestResult{
					schedulerDropped: true,
					schedulerLag:     schedulerLag,
				}
				continue
			}

			select {
			case semaphore <- struct{}{}:
				wg.Go(func() {
					defer func() {
						<-semaphore
					}()

					requestsResult := t.sendRequest(requestsCtx, task)
					requestsResult.schedulerLag = schedulerLag
					requestsCh <- requestsResult
				})
			default:
				requestsCh <- RequestResult{schedulerLag: schedulerLag}
			}
		case <-deadlineCtx.Done():
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			break loop
		case <-ctx.Done():
			err = ctx.Err()
			break loop
		}
	}

	<-deadlineCtx.Done()

	if ctx.Err() != nil {
		err = ctx.Err()
	}

	requestsDone := make(chan struct{})

	go func() {
		wg.Wait()
		close(requestsDone)
	}()

	drainTimer := time.NewTimer(time.Duration(*task.DrainTimeoutSeconds) * time.Second)
	defer drainTimer.Stop()

	select {
	case <-drainTimer.C:
		callRequestsEnd()
		<-requestsDone
	case <-requestsDone:
	}

	return err
}

func (t *HTTPLoadTester) collectResults(targetRPS int, durationSeconds int, requestsCh <-chan RequestResult) HTTPLoadTesterResult {
	total := HTTPLoadTesterResult{
		TargetRPS:       targetRPS,
		DurationSeconds: durationSeconds,
	}

	for rr := range requestsCh {
		total.SchedulerTotalLagMs += float64(rr.schedulerLag) / float64(time.Millisecond)

		if rr.schedulerDropped {
			total.SchedulerDropped++
			continue
		}

		if !rr.sent {
			total.Dropped++
			continue
		}

		total.TotalSent++

		if rr.err != nil {
			total.TransportErrors++
			continue
		}

		total.Completed++

		if rr.responseTooLarge {
			total.ResponseTooLarge++
		}

		total.LatencyTotalMs += float64(rr.finishedAt.Sub(rr.startedAt)) / float64(time.Millisecond)
	}

	if durationSeconds > 0 {
		total.ActualRPS = float64(total.TotalSent) / float64(durationSeconds)
	}

	if total.Completed > 0 {
		total.AvgLatencyMs = total.LatencyTotalMs / float64(total.Completed)
	}

	totalScheduled := float64(targetRPS) * float64(durationSeconds)

	if totalScheduled > 0 {
		total.AvgSchedulerLagMs = total.SchedulerTotalLagMs / totalScheduled
	}

	return total
}

func (t *HTTPLoadTester) validateTaskPayload(taskPayload json.RawMessage) (HTTPLoadTesterPayload, error) {
	var payload HTTPLoadTesterPayload

	if err := json.Unmarshal(taskPayload, &payload); err != nil {
		return payload, fmt.Errorf("invalid payload: %v", err)
	}

	var errorsTotal []error

	if !isValidHTTPURL(payload.URL) {
		errorsTotal = append(errorsTotal, fmt.Errorf("url is not valid: %s", payload.URL))
	}

	payload.Method = strings.ToUpper(strings.TrimSpace(payload.Method))

	if !slices.Contains([]string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}, payload.Method) {
		errorsTotal = append(errorsTotal, fmt.Errorf("method is not valid: %s", payload.Method))
	}

	if payload.Headers == nil {
		payload.Headers = &map[string]string{}
	}

	errorsTotal = append(errorsTotal, validateHeaders(*payload.Headers)...)
	errorsTotal = append(errorsTotal, validateBody(payload.Body, t.config.MaxBodySize)...)

	if payload.MaxInFlight == nil {
		defaultValue := DefaultMaxInFlight
		payload.MaxInFlight = &defaultValue
	}

	if *payload.MaxInFlight <= 0 {
		errorsTotal = append(errorsTotal, fmt.Errorf("max_in_flight should be positive number, got: %d", *payload.MaxInFlight))
	}

	if *payload.MaxInFlight > t.config.MaxInFlight {
		errorsTotal = append(errorsTotal, fmt.Errorf("max_in_flight is more than max, value: %d, max: %d", *payload.MaxInFlight, t.config.MaxInFlight))
	}

	if payload.RequestTimeoutSeconds == nil {
		defaultValue := DefaultRequestTimeoutSeconds
		payload.RequestTimeoutSeconds = &defaultValue
	}

	if *payload.RequestTimeoutSeconds <= 0 {
		errorsTotal = append(errorsTotal, fmt.Errorf("request_timeout_seconds should be positive number, got: %d", *payload.RequestTimeoutSeconds))
	}

	if payload.TargetRPS <= 0 {
		errorsTotal = append(errorsTotal, fmt.Errorf("target_rps should be positive number, got: %d", payload.TargetRPS))
	}

	if payload.TargetRPS > t.config.MaxRps {
		errorsTotal = append(errorsTotal, fmt.Errorf("target_rps is more than limit, value: %d, max: %d", payload.TargetRPS, t.config.MaxRps))
	}

	if payload.DurationSeconds <= 0 {
		errorsTotal = append(errorsTotal, fmt.Errorf("duration_seconds should be positive number, got: %d", payload.DurationSeconds))
	}

	if payload.DurationSeconds > t.config.MaxDuration {
		errorsTotal = append(errorsTotal, fmt.Errorf("duration_seconds is more than limit, value: %d, max: %d", payload.DurationSeconds, t.config.MaxDuration))
	}

	if payload.DrainTimeoutSeconds == nil {
		defaultValue := DefaultDrainTimeoutSeconds
		payload.DrainTimeoutSeconds = &defaultValue
	}

	if *payload.DrainTimeoutSeconds <= 0 {
		errorsTotal = append(errorsTotal, fmt.Errorf("drain_timeout_seconds should be positive number, got: %d", *payload.DrainTimeoutSeconds))
	}

	return payload, errors.Join(errorsTotal...)
}

func (t *HTTPLoadTester) sendRequest(ctx context.Context, task HTTPLoadTesterPayload) RequestResult {
	if err := ctx.Err(); err != nil {
		return RequestResult{err: err}
	}

	var bodyReader io.Reader

	if task.Body != nil {
		bodyReader = strings.NewReader(*task.Body)
	}

	reqCtx, reqCtxCancel := context.WithTimeout(ctx, time.Duration(*task.RequestTimeoutSeconds)*time.Second)
	defer reqCtxCancel()

	req, err := http.NewRequestWithContext(reqCtx, task.Method, task.URL, bodyReader)

	if err != nil {
		return RequestResult{err: err}
	}

	if task.Headers != nil {
		for headerKey, headerValue := range *task.Headers {
			req.Header.Set(headerKey, headerValue)
		}
	}

	startedAt := time.Now()
	resp, requestErr := t.client.Do(req)

	result := RequestResult{
		sent:      true,
		startedAt: startedAt,
		err:       requestErr,
	}

	if resp != nil {
		result.statusCode = resp.StatusCode
		limit := int64(t.config.MaxBodySize)

		n, bodyErr := io.Copy(io.Discard, io.LimitReader(resp.Body, limit+1))
		resp.Body.Close()

		if n > limit {
			result.responseTooLarge = true
		} else if result.err == nil {
			result.err = bodyErr
		}
	}

	result.finishedAt = time.Now()

	return result
}

func isValidHTTPURL(rawURL string) bool {
	u, err := url.ParseRequestURI(rawURL)
	if err != nil {
		return false
	}

	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}

	return true
}

func validateHeaders(headers map[string]string) []error {
	var errs []error

	for name, value := range headers {
		if !httpguts.ValidHeaderFieldName(name) {
			errs = append(errs, fmt.Errorf("invalid header name: %q", name))
		}

		if strings.ContainsAny(value, "\r\n") {
			errs = append(errs, fmt.Errorf("invalid value for header %q", name))
		}
	}

	return errs
}

func validateBody(body *string, maxBodySize int) []error {
	var errs []error

	if body == nil {
		return errs
	}

	if len(*body) > maxBodySize {
		errs = append(errs, fmt.Errorf("body size exceeds maximum allowed size: %d bytes", maxBodySize))
	}

	return errs
}
