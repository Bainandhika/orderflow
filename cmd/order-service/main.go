package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	orderv1 "orderflow/gen/order/v1"
	"orderflow/internal/app"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx := context.Background()
	db, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://orderflow:orderflow@localhost:5432/orderflow?sslmode=disable"))
	if err != nil {
		log.Error("database connect", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	for i := 0; i < 30; i++ {
		if err = db.Ping(ctx); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		log.Error("database unavailable", "error", err)
		os.Exit(1)
	}
	if _, err = db.Exec(ctx, `CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, customer_name text NOT NULL, amount bigint NOT NULL CHECK (amount > 0), status text NOT NULL DEFAULT 'created', created_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		log.Error("orders schema migration", "error", err)
		os.Exit(1)
	}
	if _, err = db.Exec(ctx, `CREATE TABLE IF NOT EXISTS outbox (id bigserial PRIMARY KEY, order_id text NOT NULL REFERENCES orders(id), event_type text NOT NULL, payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz)`); err != nil {
		log.Error("schema migration", "error", err)
		os.Exit(1)
	}
	cache := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379")})
	store := app.NewStore(db, cache, log)
	service := app.NewService(store)

	gs := grpc.NewServer()
	orderv1.RegisterOrderServiceServer(gs, app.NewGRPCServer(service))
	reflection.Register(gs)
	go func() {
		l, e := net.Listen("tcp", env("GRPC_ADDR", ":50051"))
		if e != nil {
			log.Error("grpc listen", "error", e)
			os.Exit(1)
		}
		if e = gs.Serve(l); e != nil {
			log.Error("grpc serve", "error", e)
			os.Exit(1)
		}
	}()

	brokers := strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")
	go app.RunOutbox(ctx, store, &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: "order.created", Balancer: &kafka.Hash{}}, duration(env("OUTBOX_POLL_INTERVAL", "1s")), log)

	page := template.Must(template.ParseFiles("web/index.html"))
	server := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: newMux(service, page, log), ReadHeaderTimeout: 5 * time.Second}
	log.Info("http server listening", "addr", server.Addr)
	if err = server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http serve", "error", err)
		os.Exit(1)
	}
}

func newMux(service *app.Service, page *template.Template, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r, env("API_KEY", "local-dev-key-change-me")) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var in app.CreateOrder
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&in); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		order, err := service.Create(r.Context(), in)
		if err != nil {
			if errors.Is(err, app.ErrInvalid) {
				http.Error(w, err.Error(), http.StatusBadRequest)
			} else {
				log.Error("create order failed", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = jsonEncode(w, order)
	})
	mux.HandleFunc("GET /orders/", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r, env("API_KEY", "local-dev-key-change-me")) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/orders/")
		if id == "" || strings.Contains(id, "/") {
			http.NotFound(w, r)
			return
		}
		order, err := service.Get(r.Context(), id)
		if errors.Is(err, app.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			log.Error("get order failed", "order_id", id, "error", err)
			http.Error(w, "internal error", 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = jsonEncode(w, order)
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		orders, err := service.List(r.Context())
		if err != nil {
			log.Error("list orders failed", "error", err)
			http.Error(w, "internal error", 500)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = page.Execute(w, struct{ Orders []app.Order }{orders})
	})
	mux.HandleFunc("POST /ui/orders", func(w http.ResponseWriter, r *http.Request) {
		origin, referer, fetchSite := r.Header.Get("Origin"), r.Referer(), r.Header.Get("Sec-Fetch-Site")
		if !allowedUIOrigin(origin, referer, fetchSite, r.Host) {
			log.Warn("ui origin rejected", "method", r.Method, "host", r.Host, "origin", origin, "referer_present", referer != "", "sec_fetch_site", fetchSite)
			http.Error(w, "forbidden", 403)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, "invalid form", 400)
			return
		}
		amount, err := strconv.ParseInt(r.FormValue("amount"), 10, 64)
		if err != nil {
			http.Error(w, "invalid amount", 400)
			return
		}
		if _, err = service.Create(r.Context(), app.CreateOrder{CustomerName: r.FormValue("customer_name"), Amount: amount}); err != nil {
			http.Error(w, "invalid order", 400)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	return securityHeaders(mux)
}

func allowedUIOrigin(origin, referer, fetchSite, requestHost string) bool {
	if fetchSite != "" && fetchSite != "same-origin" {
		return false
	}
	if origin != "" && origin != "null" {
		return sameLocalOrigin(origin, requestHost)
	}
	return fetchSite == "same-origin" || (referer != "" && sameLocalReferer(referer, requestHost))
}

func sameLocalOrigin(origin, requestHost string) bool {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	return sameLocalHost(u, requestHost)
}

func sameLocalReferer(referer, requestHost string) bool {
	u, err := url.Parse(referer)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Hostname() == "" {
		return false
	}
	return sameLocalHost(u, requestHost)
}

func sameLocalHost(u *url.URL, requestHost string) bool {
	requestURL, err := url.Parse("//" + requestHost)
	if err != nil || requestURL.Hostname() == "" || u.Hostname() == "" {
		return false
	}
	if u.Port() != requestURL.Port() {
		return false
	}
	originHost, requestHostname := strings.ToLower(u.Hostname()), strings.ToLower(requestURL.Hostname())
	if originHost == requestHostname {
		return true
	}
	loopback := func(host string) bool { return host == "localhost" || host == "127.0.0.1" || host == "::1" }
	return loopback(originHost) && loopback(requestHostname)
}

func authorized(r *http.Request, key string) bool {
	got := r.Header.Get("X-API-Key")
	return len(got) == len(key) && subtle.ConstantTimeCompare([]byte(got), []byte(key)) == 1
}
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'")
		next.ServeHTTP(w, r)
	})
}
func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
func duration(s string) time.Duration {
	d, e := time.ParseDuration(s)
	if e != nil || d <= 0 {
		return time.Second
	}
	return d
}
func jsonEncode(w http.ResponseWriter, value any) error { return json.NewEncoder(w).Encode(value) }
