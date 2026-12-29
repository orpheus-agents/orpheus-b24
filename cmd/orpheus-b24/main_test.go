package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthcheckUsesConfiguredListener(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			t.Errorf("path %q", r.URL.Path)
		}
	}))
	defer srv.Close()
	address := srv.Listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []string{address, ":" + port, "0.0.0.0:" + port} {
		t.Setenv("LISTEN_ADDR", a)
		if err := run(t.Context(), []string{"healthcheck"}); err != nil {
			t.Fatal(a, err)
		}
	}
}

func TestRetentionDays(t *testing.T) {
	for input, want := range map[string]int{"": 30, "0": 0, "7": 7, "-1": -1, "oops": -1, "36501": -1} {
		got, err := retentionDays(input)
		if (err != nil) != (want < 0) || err == nil && got != want {
			t.Errorf("%q: %d %v", input, got, err)
		}
	}
}
