package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

const (
	DefaultForgeRequestTimeout          = "10"
	DefaultHTTPLoadTesterMaxRps         = "500"
	DefaultHTTPLoadTesterMaxDuration    = "300"
	DefaultHTTPLoadTesterMaxInFlight    = "500"
	DefaultHTTPLoadTesterMaxBodySize    = "1048576"
	DefaultHTTPLoadTesterRequestTimeout = "10"
)

type HTTPTesterConfig struct {
	MaxRps      int
	MaxDuration int
	MaxInFlight int
	MaxBodySize int
	MaxTimeout  int
}

type Config struct {
	ForgeURL            string
	ForgeRequestTimeout int
	BootstrapToken      string
	Capabilities        []string
	HTTPTester          HTTPTesterConfig
}

func Load() (Config, error) {
	forgeURL := getEnv("WORKER_FORGE_URL", "")
	if forgeURL == "" {
		return Config{}, errors.New("env WORKER_FORGE_URL not specified")
	}

	forgeRequestTimeoutString := getEnv("WORKER_FORGE_REQUEST_TIMEOUT", DefaultForgeRequestTimeout)
	forgeRequestTimeout, err := strconv.Atoi(forgeRequestTimeoutString)
	if err != nil {
		return Config{}, fmt.Errorf("env WORKER_FORGE_REQUEST_TIMEOUT is not valid: %s, err: %v", forgeRequestTimeoutString, err)
	} else if forgeRequestTimeout <= 0 {
		return Config{}, fmt.Errorf("env WORKER_FORGE_REQUEST_TIMEOUT should be positive number, got: %d", forgeRequestTimeout)
	}

	bootstrapToken := getEnv("WORKER_BOOTSTRAP_TOKEN", "")
	if bootstrapToken == "" {
		return Config{}, errors.New("env WORKER_BOOTSTRAP_TOKEN not specified")
	}

	capabilitiesString := getEnv("WORKER_CAPABILITIES", "")
	if capabilitiesString == "" {
		return Config{}, errors.New("env WORKER_CAPABILITIES not specified")
	}

	capabilities := make([]string, 0)

	seen := make(map[string]struct{})

	for _, value := range strings.Split(capabilitiesString, ",") {
		capability := strings.TrimSpace(value)

		if capability == "" {
			return Config{}, errors.New("env WORKER_CAPABILITIES contains empty value")
		}

		if _, exists := seen[capability]; exists {
			return Config{}, errors.New("env WORKER_CAPABILITIES contains duplicate values")
		}

		seen[capability] = struct{}{}
		capabilities = append(capabilities, capability)
	}

	httpTesterConfigItem, err := getHTTPLoadTesterValues()
	if err != nil {
		return Config{}, err
	}

	return Config{
		ForgeURL:            forgeURL,
		BootstrapToken:      bootstrapToken,
		Capabilities:        capabilities,
		HTTPTester:          httpTesterConfigItem,
		ForgeRequestTimeout: forgeRequestTimeout,
	}, nil
}

func getHTTPLoadTesterValues() (HTTPTesterConfig, error) {
	var errs []error

	maxRpsString := getEnv("WORKER_HTTP_LOAD_TESTER_MAX_RPS", DefaultHTTPLoadTesterMaxRps)
	maxRps, err := strconv.Atoi(maxRpsString)
	if err != nil {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_RPS is not valid: %s, err: %v", maxRpsString, err))
	} else if maxRps <= 0 {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_RPS should be positive number, got: %d", maxRps))
	}

	maxDurationString := getEnv("WORKER_HTTP_LOAD_TESTER_MAX_DURATION", DefaultHTTPLoadTesterMaxDuration)
	maxDuration, err := strconv.Atoi(maxDurationString)
	if err != nil {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_DURATION is not valid: %s, err: %v", maxDurationString, err))
	} else if maxDuration <= 0 {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_DURATION should be positive number, got: %d", maxDuration))
	}

	maxInFlightString := getEnv("WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT", DefaultHTTPLoadTesterMaxInFlight)
	maxInFlight, err := strconv.Atoi(maxInFlightString)
	if err != nil {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT is not valid: %s, err: %v", maxInFlightString, err))
	} else if maxInFlight <= 0 {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT should be positive number, got: %d", maxInFlight))
	}

	maxBodySizeString := getEnv("WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE", DefaultHTTPLoadTesterMaxBodySize)
	maxBodySize, err := strconv.Atoi(maxBodySizeString)
	if err != nil {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE is not valid: %s, err: %v", maxBodySizeString, err))
	} else if maxBodySize < 0 {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE should be positive number or zero, got: %d", maxBodySize))
	}

	maxRequestTimeoutString := getEnv("WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT", DefaultHTTPLoadTesterRequestTimeout)
	maxRequestTimeout, err := strconv.Atoi(maxRequestTimeoutString)
	if err != nil {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT is not valid: %s, err: %v", maxRequestTimeoutString, err))
	} else if maxRequestTimeout <= 0 {
		errs = append(errs, fmt.Errorf("env WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT should be positive number, got: %d", maxRequestTimeout))
	}

	joinedErrors := errors.Join(errs...)

	if joinedErrors != nil {
		return HTTPTesterConfig{}, joinedErrors
	}

	return HTTPTesterConfig{
		MaxRps:      maxRps,
		MaxDuration: maxDuration,
		MaxInFlight: maxInFlight,
		MaxBodySize: maxBodySize,
		MaxTimeout:  maxRequestTimeout,
	}, nil
}

func getEnv(key string, fallback string) string {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}

	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}

	return value
}
