package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestConfigFileDecodedOnce covers JSON config files, which are also valid
// YAML: each config must be returned once, not once per decoder, or every
// adapter in the file starts twice (a fixed-port listener then fails to
// bind, a polling adapter ships every event twice).
func TestConfigFileDecodedOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		data  string
		ports []uint16
	}{
		{"JSON", `{"syslog":{"port":1514}}`, []uint16{1514}},
		{"JSON stream", `{"syslog":{"port":1514}}` + "\n" + `{"syslog":{"port":1515}}`, []uint16{1514, 1515}},
		{"YAML", "syslog:\n  port: 1514\n", []uint16{1514}},
		{"YAML documents", "syslog:\n  port: 1514\n---\nsyslog:\n  port: 1515\n", []uint16{1514, 1515}},
		{"YAML flow mapping", "{syslog: {port: 1514}}\n", []uint16{1514}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
				t.Fatal(err)
			}
			configs, err := parseConfigsFromFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(configs) != len(tc.ports) {
				t.Fatalf("got %d configs, want %d", len(configs), len(tc.ports))
			}
			for i, c := range configs {
				if c.Syslog.Port != tc.ports[i] {
					t.Errorf("config %d: port %d, want %d", i, c.Syslog.Port, tc.ports[i])
				}
			}
		})
	}
}

func TestConfigFileInvalidIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte("syslog: [unclosed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parseConfigsFromFile(path); err == nil {
		t.Fatal("expected a decoding error")
	}
}
