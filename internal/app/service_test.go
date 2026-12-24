package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

type fakeRepo struct {
	created   Order
	payload   []byte
	events    []PendingEvent
	published []int64
}

func (f *fakeRepo) Create(_ context.Context, o Order, p []byte) error {
	f.created = o
	f.payload = p
	return nil
}
func (f *fakeRepo) Get(context.Context, string) (Order, error)           { return Order{}, nil }
func (f *fakeRepo) List(context.Context) ([]Order, error)                { return nil, nil }
func (f *fakeRepo) MarkNotified(context.Context, string) error           { return nil }
func (f *fakeRepo) Pending(context.Context, int) ([]PendingEvent, error) { return f.events, nil }
func (f *fakeRepo) Published(_ context.Context, id int64) error {
	f.published = append(f.published, id)
	return nil
}

func TestCreateValidatesAndPersistsOrderEvent(t *testing.T) {
	repo := &fakeRepo{}
	svc := NewService(repo)
	if _, err := svc.Create(context.Background(), CreateOrder{CustomerName: "  ", Amount: 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("blank name: %v", err)
	}
	if _, err := svc.Create(context.Background(), CreateOrder{CustomerName: "A", Amount: 0}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("amount: %v", err)
	}
	o, err := svc.Create(context.Background(), CreateOrder{CustomerName: " Ada ", Amount: 42})
	if err != nil {
		t.Fatal(err)
	}
	if o.CustomerName != "Ada" || o.Status != "created" || len(repo.payload) == 0 || repo.created.ID != o.ID {
		t.Fatalf("unexpected persisted order: %#v", o)
	}
}

type fakeWriter struct {
	messages []kafka.Message
	err      error
}

func (f *fakeWriter) WriteMessages(_ context.Context, m ...kafka.Message) error {
	f.messages = append(f.messages, m...)
	return f.err
}
func TestOutboxPublishFailureLeavesEventPending(t *testing.T) {
	repo := &fakeRepo{events: []PendingEvent{{ID: 4, OrderID: "o-1", Payload: []byte(`{"order_id":"o-1"}`)}}}
	writer := &fakeWriter{err: errors.New("broker down")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		RunOutbox(ctx, repo, writer, time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	<-done
	if len(writer.messages) == 0 {
		t.Fatal("expected publish attempt")
	}
	if len(repo.published) != 0 {
		t.Fatalf("failed message marked published: %v", repo.published)
	}
}
