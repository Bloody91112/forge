package task

import (
	"context"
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
	TargetRPS       int     `json:"target_rps"`
	ActualRPS       float64 `json:"actual_rps"`
	TotalSent       int     `json:"total_sent"`
	Completed       int     `json:"completed"`
	TransportErrors int     `json:"transport_errors"`
	Dropped         int     `json:"dropped"`
	LatencyTotalMs  float64 `json:"latency_total_ms"`
	AvgLatencyMs    float64 `json:"avg_latency_ms"`
	DurationSeconds int     `json:"duration_seconds"`
}

type SecondResult struct {
	total        int
	sent         int
	completed    int
	errors       int
	dropped      int
	latencyTotal time.Duration
	latencyMin   time.Duration
	latencyMax   time.Duration
	statusCodes  map[int]int
}

type RequestResult struct {
	sent       bool
	startedAt  time.Time
	finishedAt time.Time
	statusCode int
	err        error
}

type HTTPLoadTester struct {
	client *http.Client
	config config.HTTPTesterConfig
}

func NewHTTPLoadTester(client *http.Client, config config.HTTPTesterConfig) *HTTPLoadTester {
	return &HTTPLoadTester{
		client: client,
		config: config,
	}
}

func (t *HTTPLoadTester) HandleTask(ctx context.Context, task Task) (ServiceResult, error) {
	taskPayload, validationsErrs := t.validateTaskPayload(task.Payload)

	if validationsErrs != nil {
		return invalidPayloadResult(fmt.Sprintf("task payload validation failed: %v", validationsErrs)), nil
	}

	t.client.Timeout = time.Duration(*taskPayload.RequestTimeoutSeconds) * time.Second

	deadline := time.Now().Add(time.Duration(taskPayload.DurationSeconds) * time.Second)
	deadlineCtx, callDeadline := context.WithDeadline(ctx, deadline)
	defer callDeadline()

	resultsCh := make(chan SecondResult)
	collectedTotalResult := make(chan HTTPLoadTesterResult, 1)

	go func() {
		collectedTotalResult <- t.collectResults(taskPayload.TargetRPS, taskPayload.DurationSeconds, resultsCh)
	}()

	var loadsWG sync.WaitGroup
	var err error

	loadsWG.Go(func() {
		t.makeOneSecondLoad(deadlineCtx, resultsCh, taskPayload.TargetRPS, taskPayload.URL)
	})

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

loop:
	for {
		select {
		case <-ctx.Done():
			err = ctx.Err()
			break loop
		case <-deadlineCtx.Done():
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			break loop
		case <-ticker.C:
			if ctx.Err() != nil {
				err = ctx.Err()
				break loop
			}

			if deadlineCtx.Err() != nil {
				break loop
			}

			if !time.Now().Before(deadline) {
				break loop
			}

			loadsWG.Go(func() {
				t.makeOneSecondLoad(deadlineCtx, resultsCh, taskPayload.TargetRPS, taskPayload.URL)
			})
		}
	}

	loadsWG.Wait()
	close(resultsCh)

	totalResult := <-collectedTotalResult

	return ServiceResult{Result: totalResult}, err
}

func (t *HTTPLoadTester) makeOneSecondLoad(ctx context.Context, resultsCh chan<- SecondResult, targetRPS int, URL string) {
	oneSecCtx, oneSecCancel := context.WithDeadline(ctx, time.Now().Add(time.Second))
	defer oneSecCancel()

	var wg sync.WaitGroup

	requestsCh := make(chan RequestResult, targetRPS)

	for range targetRPS {
		wg.Go(func() {
			if err := oneSecCtx.Err(); err != nil {
				requestsCh <- RequestResult{err: err}
				return
			}

			req, err := http.NewRequestWithContext(oneSecCtx, http.MethodGet, URL, nil)

			if err != nil {
				requestsCh <- RequestResult{err: err}
				return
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

				_, bodyErr := io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				if result.err == nil {
					result.err = bodyErr
				}
			}

			result.finishedAt = time.Now()

			requestsCh <- result
		})
	}

	wg.Wait()
	close(requestsCh)

	sr := SecondResult{statusCodes: make(map[int]int)}

	for rr := range requestsCh {
		sr.total++

		if !rr.sent {
			sr.dropped++
			continue
		}

		sr.sent++

		if rr.err != nil {
			sr.errors++
			continue
		}

		sr.completed++
		sr.statusCodes[rr.statusCode]++

		latency := rr.finishedAt.Sub(rr.startedAt)
		sr.latencyTotal += latency

		if sr.completed == 1 || latency < sr.latencyMin {
			sr.latencyMin = latency
		}

		if latency > sr.latencyMax {
			sr.latencyMax = latency
		}
	}

	resultsCh <- sr
}

func (t *HTTPLoadTester) collectResults(targetRPS int, durationSeconds int, resultCh <-chan SecondResult) HTTPLoadTesterResult {
	total := HTTPLoadTesterResult{
		TargetRPS:       targetRPS,
		DurationSeconds: durationSeconds,
	}

	for sr := range resultCh {
		total.TotalSent += sr.sent
		total.Completed += sr.completed
		total.TransportErrors += sr.errors
		total.Dropped += sr.dropped
		total.LatencyTotalMs += float64(sr.latencyTotal) / float64(time.Millisecond)

	}

	if durationSeconds > 0 {
		total.ActualRPS = float64(total.TotalSent) / float64(durationSeconds)
	}

	if total.Completed > 0 {
		total.AvgLatencyMs = total.LatencyTotalMs / float64(total.Completed)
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
