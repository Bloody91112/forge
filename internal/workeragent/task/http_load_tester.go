package task

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"forge/internal/workeragent/config"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	TargetRPS             int            `json:"target_rps"`
	ActualRPS             float64        `json:"actual_rps"`
	TotalSent             int            `json:"total_sent"`
	Completed             int            `json:"completed"`
	TransportErrors       int            `json:"transport_errors"`
	Dropped               int            `json:"dropped"`
	SchedulerDropped      int            `json:"scheduler_dropped"`
	SchedulerTotalLagMs   float64        `json:"scheduler_total_lag_ms"`
	AvgSchedulerLagMs     float64        `json:"avg_scheduler_lag_ms"`
	ResponseTooLarge      int            `json:"response_too_large"`
	LatencyTotalMs        float64        `json:"latency_total_ms"`
	AvgLatencyMs          float64        `json:"avg_latency_ms"`
	DurationSeconds       int            `json:"duration_seconds"`
	ActualDurationMs      float64        `json:"actual_duration_ms"`
	RequestsWritten       int            `json:"requests_written"`
	HTTPStatusCodes       map[string]int `json:"http_status_codes"`
	TransportErrorTypes   map[string]int `json:"transport_error_types"`
	TransportErrorSamples []string       `json:"transport_error_samples"`
}

type RequestResult struct {
	sent                 bool
	startedAt            time.Time
	finishedAt           time.Time
	statusCode           int
	err                  error
	responseTooLarge     bool
	schedulerDropped     bool
	schedulerLag         time.Duration
	requestsWritten      bool
	transportErrorType   string
	transportErrorSample string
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

	go func() {
		totalResultCh <- t.collectResults(task.TargetRPS, task.DurationSeconds, requestsCh)
	}()

	actualDuration, err := t.startTest(ctx, task, requestsCh)

	close(requestsCh)

	totalResult := <-totalResultCh
	totalResult.ActualDurationMs = float64(actualDuration) / float64(time.Millisecond)

	if actualDuration > 0 {
		totalResult.ActualRPS = float64(totalResult.TotalSent) / actualDuration.Seconds()
	}

	return ServiceResult{Result: totalResult}, err
}

func (t *HTTPLoadTester) startTest(ctx context.Context, task HTTPLoadTesterPayload, requestsCh chan<- RequestResult) (time.Duration, error) {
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
	actualDuration := time.Since(startAt)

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

	return actualDuration, err
}

func (t *HTTPLoadTester) collectResults(targetRPS int, durationSeconds int, requestsCh <-chan RequestResult) HTTPLoadTesterResult {
	total := HTTPLoadTesterResult{
		TargetRPS:           targetRPS,
		DurationSeconds:     durationSeconds,
		HTTPStatusCodes:     make(map[string]int),
		TransportErrorTypes: make(map[string]int),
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

		if rr.requestsWritten {
			total.RequestsWritten++
		}

		if rr.statusCode > 0 {
			total.HTTPStatusCodes[strconv.Itoa(rr.statusCode)]++
		}

		total.LatencyTotalMs += float64(rr.finishedAt.Sub(rr.startedAt)) / float64(time.Millisecond)

		if rr.err != nil {
			total.TransportErrors++

			if rr.transportErrorType != "" {
				total.TransportErrorTypes[rr.transportErrorType]++
			}

			if rr.transportErrorSample != "" && len(total.TransportErrorSamples) < 5 {
				total.TransportErrorSamples = append(total.TransportErrorSamples, rr.transportErrorSample)
			}

			continue
		}

		total.Completed++

		if rr.responseTooLarge {
			total.ResponseTooLarge++
		}
	}

	if durationSeconds > 0 {
		total.ActualRPS = float64(total.TotalSent) / float64(durationSeconds)
	}

	if total.TotalSent > 0 {
		total.AvgLatencyMs = total.LatencyTotalMs / float64(total.TotalSent)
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

	var requestsWritten bool

	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				requestsWritten = true
			}
		},
	}

	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))

	startedAt := time.Now()
	resp, requestErr := t.client.Do(req)

	result := RequestResult{
		sent:            true,
		startedAt:       startedAt,
		err:             requestErr,
		requestsWritten: requestsWritten,
	}

	if requestErr != nil {
		result.transportErrorType = classifyTransportError(requestErr)
		result.transportErrorSample = formatTransportErrorSample(requestErr, result.transportErrorType, task.URL)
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

			if bodyErr != nil {
				result.transportErrorType = "body_read"
				result.transportErrorSample = formatTransportErrorSample(bodyErr, result.transportErrorType, task.URL)
			}
		}
	}

	result.finishedAt = time.Now()

	return result
}

func classifyTransportError(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}

	if errors.Is(err, context.Canceled) {
		return "canceled"
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "dns"
	}

	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(err, syscall.EHOSTUNREACH):
		return "host_unreachable"
	case errors.Is(err, syscall.ENETUNREACH):
		return "network_unreachable"
	case errors.Is(err, syscall.EADDRNOTAVAIL):
		return "address_unavailable"
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}

	return "other"
}

func formatTransportErrorSample(err error, category string, rawURL string) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}

	message := err.Error()

	if parsedURL, parseErr := url.Parse(rawURL); parseErr == nil {
		safeURL := *parsedURL
		safeURL.User = nil
		safeURL.RawQuery = ""
		safeURL.Fragment = ""

		message = strings.ReplaceAll(message, rawURL, safeURL.String())
	}

	sample := category + ": " + message
	if len(sample) > 256 {
		sample = sample[:256]
	}

	return sample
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
