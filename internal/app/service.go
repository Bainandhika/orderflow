package app

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

var ErrInvalid = errors.New("customer_name is required and amount must be a positive integer")
var ErrNotFound = errors.New("order not found")

type Order struct {
	ID           string    `json:"id"`
	CustomerName string    `json:"customer_name"`
	Amount       int64     `json:"amount"`
	Status       string    `json:"status"`
	CreatedAt    time.Time `json:"created_at"`
}
type CreateOrder struct {
	CustomerName string `json:"customer_name"`
	Amount       int64  `json:"amount"`
}
type Event struct {
	OrderID   string    `json:"order_id"`
	Amount    int64     `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}
type Repository interface {
	Create(context.Context, Order, []byte) error
	Get(context.Context, string) (Order, error)
	List(context.Context) ([]Order, error)
	MarkNotified(context.Context, string) error
	Pending(context.Context, int) ([]PendingEvent, error)
	Published(context.Context, int64) error
}
type PendingEvent struct {
	ID      int64
	OrderID string
	Payload []byte
}
type Service struct{ repo Repository }

func NewService(repo Repository) *Service { return &Service{repo: repo} }
func (s *Service) Create(ctx context.Context, in CreateOrder) (Order, error) {
	in.CustomerName = strings.TrimSpace(in.CustomerName)
	if in.CustomerName == "" || in.Amount <= 0 {
		return Order{}, ErrInvalid
	}
	o := Order{ID: uuid.NewString(), CustomerName: in.CustomerName, Amount: in.Amount, Status: "created", CreatedAt: time.Now().UTC()}
	payload, _ := json.Marshal(Event{OrderID: o.ID, Amount: o.Amount, CreatedAt: o.CreatedAt})
	if err := s.repo.Create(ctx, o, payload); err != nil {
		return Order{}, err
	}
	return o, nil
}
func (s *Service) Get(ctx context.Context, id string) (Order, error) { return s.repo.Get(ctx, id) }
func (s *Service) List(ctx context.Context) ([]Order, error)         { return s.repo.List(ctx) }
func (s *Service) MarkNotified(ctx context.Context, id string) error {
	return s.repo.MarkNotified(ctx, id)
}
