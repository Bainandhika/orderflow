package main

import (
	"context"
	"encoding/json"
	"errors"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"orderflow/internal/app"
)

func TestSameLocalOrigin(t *testing.T) {
	tests := []struct {
		origin, host string
		want         bool
	}{
		{"http://localhost:8080", "localhost:8080", true},
		{"http://127.0.0.1:8080", "localhost:8080", true},
		{"http://[::1]:8080", "localhost:8080", true},
		{"http://localhost:8080/", "localhost:8080", true},
		{"http://localhost:8081", "localhost:8080", false},
		{"https://localhost:8080", "localhost:8080", true},
		{"https://example.com:8080", "localhost:8080", false},
		{"null", "localhost:8080", false},
		{"ftp://localhost:8080", "localhost:8080", false},
		{"http://user@localhost:8080", "localhost:8080", false},
		{"http://localhost:8080/path", "localhost:8080", false},
		{"http://localhost:8080?a=1", "localhost:8080", false},
		{"http://localhost:8080#frag", "localhost:8080", false},
		{"://bad", "localhost:8080", false},
	}
	for _, tt := range tests {
		if got := sameLocalOrigin(tt.origin, tt.host); got != tt.want {
			t.Errorf("sameLocalOrigin(%q, %q) = %t, want %t", tt.origin, tt.host, got, tt.want)
		}
	}
}

func TestSameLocalRefererAndHost(t *testing.T) {
	referers := []struct {
		referer, host string
		want          bool
	}{
		{"http://localhost:8080/orders", "localhost:8080", true},
		{"http://127.0.0.1:8080/", "localhost:8080", true},
		{"https://example.com:8080/", "localhost:8080", false},
		{"ftp://localhost:8080/", "localhost:8080", false},
		{"http://user@localhost:8080/", "localhost:8080", false},
		{"http:///missing-host", "localhost:8080", false},
		{"://bad", "localhost:8080", false},
	}
	for _, tt := range referers {
		if got := sameLocalReferer(tt.referer, tt.host); got != tt.want {
			t.Errorf("sameLocalReferer(%q, %q) = %t, want %t", tt.referer, tt.host, got, tt.want)
		}
	}

	u, err := url.Parse("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if sameLocalHost(u, "") {
		t.Error("expected empty requestHost to be rejected")
	}
	if sameLocalHost(u, "localhost:badport") {
		t.Error("expected invalid requestHost to be rejected")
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
		{"no Origin with external Referer", "", "https://example.com/", "", false},
		{"no Origin without same-origin signal", "", "", "", false},
		{"external origin", "https://example.com", "", "same-origin", false},
		{"same-site metadata", "http://localhost:8080", "", "same-site", false},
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

func TestAuthorized(t *testing.T) {
	const testKey = "test-api-key"
	cases := []struct {
		name   string
		header string
		want   bool
	}{
		{"exact match", testKey, true},
		{"wrong key same length", "test-api-kex", false},
		{"different length", "short", false},
		{"missing", "", false},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/orders/1", nil)
			if tt.header != "" {
				req.Header.Set("X-API-Key", tt.header)
			}
			if got := authorized(req, testKey); got != tt.want {
				t.Errorf("authorized() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestSecurityHeaders(t *testing.T) {
	called := false
	h := securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if !called || rec.Code != http.StatusNoContent {
		t.Fatalf("next handler called=%t code=%d", called, rec.Code)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("Referrer-Policy = %q", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'; style-src 'self' 'unsafe-inline'" {
		t.Errorf("Content-Security-Policy = %q", got)
	}
}

func TestEnvAndDuration(t *testing.T) {
	const key = "ORDERFLOW_TEST_ENV"
	t.Setenv(key, "")
	if got := env(key, "fallback"); got != "fallback" {
		t.Errorf("empty env = %q, want fallback", got)
	}
	t.Setenv(key, "configured")
	if got := env(key, "fallback"); got != "configured" {
		t.Errorf("set env = %q, want configured", got)
	}

	if got := duration("250ms"); got != 250*time.Millisecond {
		t.Errorf("duration(250ms) = %v", got)
	}
	for _, raw := range []string{"", "bad", "0s", "-5s"} {
		if got := duration(raw); got != time.Second {
			t.Errorf("duration(%q) = %v, want 1s", raw, got)
		}
	}
}

type failingWriter struct {
	*httptest.ResponseRecorder
	err error
}

func (f failingWriter) Write([]byte) (int, error) { return 0, f.err }

func TestJSONEncode(t *testing.T) {
	rec := httptest.NewRecorder()
	if err := jsonEncode(rec, map[string]int{"amount": 42}); err != nil {
		t.Fatalf("jsonEncode: %v", err)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"amount":42}` {
		t.Fatalf("jsonEncode output = %q", got)
	}
	wantErr := errors.New("write failed")
	if err := jsonEncode(failingWriter{ResponseRecorder: httptest.NewRecorder(), err: wantErr}, map[string]int{"amount": 42}); !errors.Is(err, wantErr) {
		t.Fatalf("jsonEncode error = %v, want %v", err, wantErr)
	}
}

type fakeRepo struct {
	created    app.Order
	createErr  error
	getOrder   app.Order
	getErr     error
	listOrders []app.Order
	listErr    error
}

func (f *fakeRepo) Create(_ context.Context, o app.Order, _ []byte) error {
	if f.createErr != nil {
		return f.createErr
	}
	f.created = o
	return nil
}
func (f *fakeRepo) Get(context.Context, string) (app.Order, error) { return f.getOrder, f.getErr }
func (f *fakeRepo) List(context.Context) ([]app.Order, error)      { return f.listOrders, f.listErr }
func (f *fakeRepo) MarkNotified(context.Context, string) error     { return nil }
func (f *fakeRepo) Pending(context.Context, int) ([]app.PendingEvent, error) {
	return nil, nil
}
func (f *fakeRepo) Published(context.Context, int64) error { return nil }

func newTestMux(t *testing.T, repo *fakeRepo) http.Handler {
	t.Helper()
	t.Setenv("API_KEY", "test-api-key")
	page, err := template.ParseFiles("../../web/index.html")
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return newMux(app.NewService(repo), page, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestMuxPostOrders(t *testing.T) {
	t.Run("unauthorized", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_name":"Ada","amount":10}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("invalid JSON and unknown fields", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		for _, body := range []string{`{bad`, `{"customer_name":"Ada","amount":10,"extra":1}`} {
			req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
			req.Header.Set("X-API-Key", "test-api-key")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q status = %d, want 400", body, rec.Code)
			}
		}
	})

	t.Run("invalid order", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_name":" ","amount":0}`))
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("internal error", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{createErr: errors.New("db down")})
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_name":"Ada","amount":10}`))
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
	})

	t.Run("created", func(t *testing.T) {
		repo := &fakeRepo{}
		h := newTestMux(t, repo)
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_name":"Ada","amount":42}`))
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201", rec.Code)
		}
		if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("missing security header")
		}
		var got app.Order
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if got.ID == "" || got.ID != repo.created.ID || got.CustomerName != "Ada" || got.Amount != 42 || got.Status != "created" {
			t.Fatalf("unexpected order: %#v", got)
		}
	})
}

func TestMuxGetOrder(t *testing.T) {
	t.Run("unauthorized", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/o-1", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("empty or nested path returns 404", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		for _, path := range []string{"/orders/", "/orders/a/b"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("X-API-Key", "test-api-key")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("path %q status = %d, want 404", path, rec.Code)
			}
		}
	})

	t.Run("not found", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{getErr: app.ErrNotFound})
		req := httptest.NewRequest(http.MethodGet, "/orders/missing", nil)
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("internal error", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{getErr: errors.New("db down")})
		req := httptest.NewRequest(http.MethodGet, "/orders/o-1", nil)
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
	})

	t.Run("found", func(t *testing.T) {
		want := app.Order{ID: "o-1", CustomerName: "Ada", Amount: 42, Status: "notified", CreatedAt: time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)}
		h := newTestMux(t, &fakeRepo{getOrder: want})
		req := httptest.NewRequest(http.MethodGet, "/orders/o-1", nil)
		req.Header.Set("X-API-Key", "test-api-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var got app.Order
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if got != want {
			t.Fatalf("got %#v, want %#v", got, want)
		}
	})
}

func TestMuxUIRoutes(t *testing.T) {
	t.Run("GET / renders orders", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{listOrders: []app.Order{{ID: "o-1", CustomerName: "Ada", Amount: 42, Status: "notified"}}})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "o-1") || !strings.Contains(body, "Ada") || !strings.Contains(body, "notified") {
			t.Fatalf("unexpected HTML body: %q", body)
		}
	})

	t.Run("GET / internal error", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{listErr: errors.New("db down")})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
	})

	t.Run("POST /ui/orders rejects external origin", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		req := httptest.NewRequest(http.MethodPost, "/ui/orders", strings.NewReader("customer_name=Ada&amount=10"))
		req.Host = "localhost:8080"
		req.Header.Set("Origin", "https://example.com")
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})

	t.Run("POST /ui/orders rejects bad form, bad amount, and invalid order", func(t *testing.T) {
		h := newTestMux(t, &fakeRepo{})
		for _, body := range []string{"amount=%zz", "customer_name=Ada&amount=abc", "customer_name=Ada&amount=0"} {
			req := httptest.NewRequest(http.MethodPost, "/ui/orders", strings.NewReader(body))
			req.Host = "localhost:8080"
			req.Header.Set("Origin", "http://localhost:8080")
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q status = %d, want 400", body, rec.Code)
			}
		}
	})

	t.Run("POST /ui/orders creates order and redirects", func(t *testing.T) {
		repo := &fakeRepo{}
		h := newTestMux(t, repo)
		req := httptest.NewRequest(http.MethodPost, "/ui/orders", strings.NewReader("customer_name=Ada&amount=75"))
		req.Host = "localhost:8080"
		req.Header.Set("Origin", "null")
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/" {
			t.Fatalf("status=%d location=%q, want 303 /", rec.Code, rec.Header().Get("Location"))
		}
		if repo.created.CustomerName != "Ada" || repo.created.Amount != 75 || repo.created.Status != "created" {
			t.Fatalf("unexpected persisted order: %#v", repo.created)
		}
	})
}
