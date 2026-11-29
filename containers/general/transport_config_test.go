package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/refractionPOINT/go-uspclient"
)

func TestAdapterTransportTimeoutsStayDisabled(t *testing.T) {
	check := func(t *testing.T, options uspclient.ClientOptions) {
		t.Helper()
		if options.LivenessTimeout == 0 || options.ReconnectTimeout == 0 {
			t.Fatal("fixture did not exercise both SDK transport timeout fields")
		}
		options = applyLogging(options)
		if options.LivenessTimeout != 0 || options.ReconnectTimeout != 0 {
			t.Fatalf("adapter launch retained transport timeouts: %v, %v", options.LivenessTimeout, options.ReconnectTimeout)
		}
		if options.Hostname != "retained" {
			t.Fatalf("adapter launch changed hostname to %q", options.Hostname)
		}
	}

	for _, tc := range []struct {
		name string
		data string
	}{
		{"JSON", `{"stdin":{"client_options":{"hostname":"retained","liveness_timeout":1000000000,"reconnect_timeout":2000000000}}}`},
		{"YAML", "stdin:\n  client_options:\n    hostname: retained\n    liveness_timeout: 1s\n    reconnect_timeout: 2s\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			configs, err := parseConfigsFromFile(path)
			if err != nil || len(configs) == 0 {
				t.Fatalf("expected at least one decoded config, got %d, %v", len(configs), err)
			}
			for _, config := range configs {
				check(t, config.Stdin.ClientOptions)
			}
		})
	}

	t.Run("CLI and environment parser", func(t *testing.T) {
		var config Configuration
		if err := parseConfigsFromParams("stdin", []string{
			"client_options.hostname=retained",
			"client_options.liveness_timeout=1000000000",
			"client_options.reconnect_timeout=2000000000",
		}, &config); err != nil {
			t.Fatal(err)
		}
		check(t, config.Stdin.ClientOptions)
	})
}
