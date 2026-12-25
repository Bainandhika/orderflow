package main

import "testing"

func TestSameLocalOrigin(t *testing.T) {
	tests := []struct {
		origin, host string
		want         bool
	}{
		{"http://localhost:8080", "localhost:8080", true},
		{"http://127.0.0.1:8080", "localhost:8080", true},
		{"http://localhost:8081", "localhost:8080", false},
		{"https://localhost:8080", "localhost:8080", true},
		{"https://example.com:8080", "localhost:8080", false},
		{"null", "localhost:8080", false},
	}
	for _, tt := range tests {
		if got := sameLocalOrigin(tt.origin, tt.host); got != tt.want {
			t.Errorf("sameLocalOrigin(%q, %q) = %t, want %t", tt.origin, tt.host, got, tt.want)
		}
	}
}

func TestAllowedUIOrigin(t *testing.T) {
	tests := []struct {
		name, origin, referer, fetchSite string
		want                             bool
	}{
		{"localhost", "http://localhost:8080", "", "same-origin", true},
		{"loopback alias", "http://127.0.0.1:8080", "", "same-origin", true},
		{"null Origin same-origin metadata", "null", "", "same-origin", true},
		{"no Origin with local Referer", "", "http://localhost:8080/", "", true},
		{"no Origin without same-origin signal", "", "", "", false},
		{"external origin", "https://example.com", "", "same-origin", false},
		{"cross-site metadata", "null", "http://localhost:8080/", "cross-site", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := allowedUIOrigin(tt.origin, tt.referer, tt.fetchSite, "localhost:8080"); got != tt.want {
				t.Errorf("allowedUIOrigin(%q, %q, %q) = %t, want %t", tt.origin, tt.referer, tt.fetchSite, got, tt.want)
			}
		})
	}
}
