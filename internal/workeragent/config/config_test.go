package config

import (
	"strings"
	"testing"
)

func setBaseEnvironment(t *testing.T) {
	t.Helper()

	t.Setenv("WORKER_FORGE_URL", "http://localhost:8080")
	t.Setenv("WORKER_FORGE_REQUEST_TIMEOUT", "")
	t.Setenv("WORKER_BOOTSTRAP_TOKEN", "test-token")
	t.Setenv("WORKER_CAPABILITIES", "sum-numbers,http-test")

	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_RPS", "")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_DURATION", "")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT", "")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE", "")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT", "")
}

func TestLoadDefaults(t *testing.T) {
	setBaseEnvironment(t)

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := HTTPTesterConfig{
		MaxRps:      500,
		MaxDuration: 300,
		MaxInFlight: 500,
		MaxBodySize: 1048576,
		MaxTimeout:  10,
	}

	if got.HTTPTester != want {
		t.Errorf("HTTPTester = %+v, want %+v", got.HTTPTester, want)
	}

	if got.ForgeRequestTimeout != 10 {
		t.Errorf("ForgeRequestTimeout = %d, want 10", got.ForgeRequestTimeout)
	}

	if got.ForgeURL != "http://localhost:8080" {
		t.Errorf("ForgeURL = %q, want %q", got.ForgeURL, "http://localhost:8080")
	}

	if got.BootstrapToken != "test-token" {
		t.Errorf("BootstrapToken = %q, want %q", got.BootstrapToken, "test-token")
	}

	if len(got.Capabilities) != 2 ||
		got.Capabilities[0] != "sum-numbers" ||
		got.Capabilities[1] != "http-test" {
		t.Errorf("Capabilities = %v, want [sum-numbers http-test]", got.Capabilities)
	}
}

func TestLoadCustomValues(t *testing.T) {
	setBaseEnvironment(t)

	t.Setenv("WORKER_FORGE_REQUEST_TIMEOUT", "15")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_RPS", "1000")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_DURATION", "600")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT", "250")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE", "2097152")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT", "20")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := HTTPTesterConfig{
		MaxRps:      1000,
		MaxDuration: 600,
		MaxInFlight: 250,
		MaxBodySize: 2097152,
		MaxTimeout:  20,
	}

	if got.HTTPTester != want {
		t.Errorf("HTTPTester = %+v, want %+v", got.HTTPTester, want)
	}

	if got.ForgeRequestTimeout != 15 {
		t.Errorf("ForgeRequestTimeout = %d, want 15", got.ForgeRequestTimeout)
	}
}

func TestLoadAllowsZeroMaxBodySize(t *testing.T) {
	setBaseEnvironment(t)
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE", "0")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if got.HTTPTester.MaxBodySize != 0 {
		t.Errorf("MaxBodySize = %d, want 0", got.HTTPTester.MaxBodySize)
	}
}

func TestLoadRejectsMissingRequiredValues(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "Forge URL", key: "WORKER_FORGE_URL"},
		{name: "bootstrap token", key: "WORKER_BOOTSTRAP_TOKEN"},
		{name: "capabilities", key: "WORKER_CAPABILITIES"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setBaseEnvironment(t)
			t.Setenv(tt.key, "")

			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}

func TestLoadRejectsInvalidNumericValues(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{
			name:  "Forge request timeout",
			key:   "WORKER_FORGE_REQUEST_TIMEOUT",
			value: "abc",
		},
		{
			name:  "HTTP tester max RPS",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_RPS",
			value: "abc",
		},
		{
			name:  "HTTP tester max duration",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_DURATION",
			value: "abc",
		},
		{
			name:  "HTTP tester max in flight",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT",
			value: "abc",
		},
		{
			name:  "HTTP tester max body size",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE",
			value: "abc",
		},
		{
			name:  "HTTP tester request timeout",
			key:   "WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT",
			value: "abc",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setBaseEnvironment(t)
			t.Setenv(tt.key, tt.value)

			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}

func TestLoadRejectsNonPositiveValues(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{
			name:  "Forge request timeout",
			key:   "WORKER_FORGE_REQUEST_TIMEOUT",
			value: "0",
		},
		{
			name:  "HTTP tester max RPS",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_RPS",
			value: "0",
		},
		{
			name:  "HTTP tester max duration",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_DURATION",
			value: "-1",
		},
		{
			name:  "HTTP tester max in flight",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT",
			value: "0",
		},
		{
			name:  "HTTP tester max body size",
			key:   "WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE",
			value: "-1",
		},
		{
			name:  "HTTP tester request timeout",
			key:   "WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT",
			value: "0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setBaseEnvironment(t)
			t.Setenv(tt.key, tt.value)

			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}

func TestLoadJoinsHTTPTesterValidationErrors(t *testing.T) {
	setBaseEnvironment(t)

	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_RPS", "0")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_DURATION", "-1")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT", "invalid")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE", "-1")
	t.Setenv("WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT", "0")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want validation errors")
	}

	for _, expected := range []string{
		"WORKER_HTTP_LOAD_TESTER_MAX_RPS",
		"WORKER_HTTP_LOAD_TESTER_MAX_DURATION",
		"WORKER_HTTP_LOAD_TESTER_MAX_IN_FLIGHT",
		"WORKER_HTTP_LOAD_TESTER_MAX_BODY_SIZE",
		"WORKER_HTTP_LOAD_TESTER_REQUEST_TIMEOUT",
	} {
		if !strings.Contains(err.Error(), expected) {
			t.Errorf("error %q does not contain %q", err, expected)
		}
	}
}

func TestLoadRejectsInvalidCapabilities(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "empty capability", value: "sum-numbers,,http-test"},
		{name: "duplicate capability", value: "sum-numbers,http-test,sum-numbers"},
		{name: "only whitespace", value: "sum-numbers,   "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setBaseEnvironment(t)
			t.Setenv("WORKER_CAPABILITIES", tt.value)

			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}
