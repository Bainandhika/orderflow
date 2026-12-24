package app

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Store struct {
	db    *pgxpool.Pool
	cache *redis.Client
	log   *slog.Logger
}

func NewStore(db *pgxpool.Pool, cache *redis.Client, log *slog.Logger) *Store {
	return &Store{db: db, cache: cache, log: log}
}
func (s *Store) Create(ctx context.Context, o Order, payload []byte) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `INSERT INTO orders(id,customer_name,amount,status,created_at) VALUES($1,$2,$3,'created',$4)`, o.ID, o.CustomerName, o.Amount, o.CreatedAt); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO outbox(order_id,event_type,payload) VALUES($1,'order.created',$2)`, o.ID, payload); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (s *Store) Get(ctx context.Context, id string) (Order, error) {
	key := "order:" + id
	if raw, err := s.cache.Get(ctx, key).Bytes(); err == nil {
		var o Order
		if json.Unmarshal(raw, &o) == nil {
			return o, nil
		}
	} else if !errors.Is(err, redis.Nil) {
		s.log.Warn("redis read failed", "order_id", id, "error", err)
	}
	o, err := scanOrder(s.db.QueryRow(ctx, `SELECT id,customer_name,amount,status,created_at FROM orders WHERE id=$1`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, ErrNotFound
		}
		return Order{}, err
	}
	if raw, err := json.Marshal(o); err == nil {
		if e := s.cache.Set(ctx, key, raw, 60*time.Second).Err(); e != nil {
			s.log.Warn("redis write failed", "order_id", id, "error", e)
		}
	}
	return o, nil
}
func (s *Store) List(ctx context.Context) ([]Order, error) {
	rows, err := s.db.Query(ctx, `SELECT id,customer_name,amount,status,created_at FROM orders ORDER BY created_at DESC LIMIT 50`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Order{}
	for rows.Next() {
		o, e := scanOrder(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

type scanner interface{ Scan(...any) error }

func scanOrder(row scanner) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.CustomerName, &o.Amount, &o.Status, &o.CreatedAt)
	return o, err
}
func (s *Store) MarkNotified(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `UPDATE orders SET status='notified' WHERE id=$1`, id)
	if err != nil {
		return err
	}
	if e := s.cache.Del(ctx, "order:"+id).Err(); e != nil {
		s.log.Warn("redis invalidation failed", "order_id", id, "error", e)
	}
	return nil
}
func (s *Store) Pending(ctx context.Context, limit int) ([]PendingEvent, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id,order_id,payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	out := []PendingEvent{}
	for rows.Next() {
		var e PendingEvent
		if err = rows.Scan(&e.ID, &e.OrderID, &e.Payload); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, e)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *Store) Published(ctx context.Context, id int64) error {
	_, err := s.db.Exec(ctx, `UPDATE outbox SET published_at=now() WHERE id=$1 AND published_at IS NULL`, id)
	return err
}
