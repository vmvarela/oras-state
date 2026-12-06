package orasstate

import "testing"

func TestNormalizeRegistryHost(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"https://ghcr.io/v1/", "ghcr.io"},
		{"GHCR.IO", "ghcr.io"},
		{"ghcr.io/", "ghcr.io"},
		{"registry.example.com:5000", "registry.example.com:5000"},
		{"https://index.docker.io/v1/", "index.docker.io"},
		{"  http://Zot.Example:5000/v1  ", "zot.example:5000"},
	}
	for _, tt := range tests {
		if got := normalizeRegistryHost(tt.input); got != tt.want {
			t.Errorf("normalizeRegistryHost(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}
