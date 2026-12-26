package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	orderv1 "orderflow/gen/order/v1"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeRepo struct {
	created      Order
	payload      []byte
	createErr    error
	getOrder     Order
	getErr       error
	listOrders   []Order
	listErr      error
	notifiedID   string
	notifyErr    error
	events       []PendingEvent
	pendingErr   error
	published    []int64
	publishedErr error
	onPending    func()
	onPublished  func()
}

func (f *fakeRepo) Create(_ context.Context, o Order, p []byte) error {
	if f.createErr != nil {
		return f.createErr
	}
	f.created = o
	f.payload = p
	return nil
}
func (f *fakeRepo) Get(context.Context, string) (Order, error) { return f.getOrder, f.getErr }
func (f *fakeRepo) List(context.Context) ([]Order, error)      { return f.listOrders, f.listErr }
func (f *fakeRepo) MarkNotified(_ context.Context, id string) error {
	f.notifiedID = id
	return f.notifyErr
}
func (f *fakeRepo) Pending(context.Context, int) ([]PendingEvent, error) {
	if f.onPending != nil {
		f.onPending()
	}
	return f.events, f.pendingErr
}
func (f *fakeRepo) Published(_ context.Context, id int64) error {
	f.published = append(f.published, id)
	if f.onPublished != nil {
		f.onPublished()
	}
	return f.publishedErr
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

func TestServiceMethodsAndErrors(t *testing.T) {
	wantErr := errors.New("db failure")
	createdAt := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)
	want := Order{ID: "o-1", CustomerName: "Ada", Amount: 42, Status: "created", CreatedAt: createdAt}
	repo := &fakeRepo{getOrder: want, listOrders: []Order{want}}
	svc := NewService(repo)

	got, err := svc.Get(context.Background(), "o-1")
	if err != nil || got != want {
		t.Fatalf("Get = (%#v, %v), want (%#v, nil)", got, err, want)
	}
	orders, err := svc.List(context.Background())
	if err != nil || len(orders) != 1 || orders[0] != want {
		t.Fatalf("List = (%#v, %v), want [%#v]", orders, err, want)
	}
	if err := svc.MarkNotified(context.Background(), "o-1"); err != nil || repo.notifiedID != "o-1" {
		t.Fatalf("MarkNotified = %v (id=%q)", err, repo.notifiedID)
	}

	repo.createErr, repo.getErr, repo.listErr, repo.notifyErr = wantErr, wantErr, wantErr, wantErr
	if _, err := svc.Create(context.Background(), CreateOrder{CustomerName: "Ada", Amount: 1}); !errors.Is(err, wantErr) {
		t.Fatalf("Create err = %v, want %v", err, wantErr)
	}
	if _, err := svc.Get(context.Background(), "o-1"); !errors.Is(err, wantErr) {
		t.Fatalf("Get err = %v, want %v", err, wantErr)
	}
	if _, err := svc.List(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("List err = %v, want %v", err, wantErr)
	}
	if err := svc.MarkNotified(context.Background(), "o-1"); !errors.Is(err, wantErr) {
		t.Fatalf("MarkNotified err = %v, want %v", err, wantErr)
	}
}

func TestGRPCServer(t *testing.T) {
	createdAt := time.Date(2026, 12, 26, 9, 0, 0, 123000000, time.UTC)
	repo := &fakeRepo{getOrder: Order{ID: "o-1", CustomerName: "Ada", Amount: 42, Status: "created", CreatedAt: createdAt}}
	srv := NewGRPCServer(NewService(repo))

	res, err := srv.GetOrder(context.Background(), &orderv1.GetOrderRequest{Id: "o-1"})
	if err != nil {
		t.Fatalf("GetOrder: %v", err)
	}
	if res.Id != "o-1" || res.CustomerName != "Ada" || res.Amount != 42 || res.Status != "created" || res.CreatedAt != "2026-12-26T09:00:00.123Z" {
		t.Fatalf("unexpected GetOrder response: %#v", res)
	}

	repo.getErr = ErrNotFound
	if _, err := srv.GetOrder(context.Background(), &orderv1.GetOrderRequest{Id: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetOrder missing code = %v, want NotFound", status.Code(err))
	}

	repo.getErr = errors.New("db down")
	if _, err := srv.GetOrder(context.Background(), &orderv1.GetOrderRequest{Id: "o-1"}); status.Code(err) != codes.Internal {
		t.Fatalf("GetOrder internal code = %v, want Internal", status.Code(err))
	}

	okRes, err := srv.MarkNotified(context.Background(), &orderv1.MarkNotifiedRequest{Id: "o-1"})
	if err != nil || !okRes.GetUpdated() || repo.notifiedID != "o-1" {
		t.Fatalf("MarkNotified = (%#v, %v, id=%q)", okRes, err, repo.notifiedID)
	}

	repo.notifyErr = errors.New("db down")
	if _, err := srv.MarkNotified(context.Background(), &orderv1.MarkNotifiedRequest{Id: "o-1"}); status.Code(err) != codes.Internal {
		t.Fatalf("MarkNotified internal code = %v, want Internal", status.Code(err))
	}
}

func TestRunOutboxOutcomes(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("publishes and marks published", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		repo := &fakeRepo{
			events:      []PendingEvent{{ID: 7, OrderID: "o-7", Payload: []byte(`{"order_id":"o-7"}`)}},
			onPublished: cancel,
		}
		writer := &fakeWriter{}
		RunOutbox(ctx, repo, writer, time.Millisecond, discard)
		if len(writer.messages) != 1 || string(writer.messages[0].Key) != "o-7" || string(writer.messages[0].Value) != `{"order_id":"o-7"}` {
			t.Fatalf("unexpected messages: %#v", writer.messages)
		}
		if len(repo.published) != 1 || repo.published[0] != 7 {
			t.Fatalf("unexpected published IDs: %v", repo.published)
		}
	})

	t.Run("pending error skips publish", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		repo := &fakeRepo{pendingErr: errors.New("poll down"), onPending: cancel}
		writer := &fakeWriter{}
		RunOutbox(ctx, repo, writer, time.Millisecond, discard)
		if len(writer.messages) != 0 || len(repo.published) != 0 {
			t.Fatalf("expected no publish on pending error, got msgs=%d pub=%d", len(writer.messages), len(repo.published))
		}
	})

	t.Run("mark published error continues to next event", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		repo := &fakeRepo{
			events: []PendingEvent{
				{ID: 1, OrderID: "o-1", Payload: []byte(`{}`)},
				{ID: 2, OrderID: "o-2", Payload: []byte(`{}`)},
			},
			publishedErr: errors.New("update failed"),
			onPublished: func() {
				calls++
				if calls == 2 {
					cancel()
				}
			},
		}
		writer := &fakeWriter{}
		RunOutbox(ctx, repo, writer, time.Millisecond, discard)
		if len(writer.messages) != 2 || len(repo.published) != 2 {
			t.Fatalf("expected both events attempted, got msgs=%d pub=%d", len(writer.messages), len(repo.published))
		}
	})
}

type fakeScanner struct {
	order Order
	err   error
}

func (f fakeScanner) Scan(dest ...any) error {
	if f.err != nil {
		return f.err
	}
	*dest[0].(*string) = f.order.ID
	*dest[1].(*string) = f.order.CustomerName
	*dest[2].(*int64) = f.order.Amount
	*dest[3].(*string) = f.order.Status
	*dest[4].(*time.Time) = f.order.CreatedAt
	return nil
}

func TestScanOrder(t *testing.T) {
	want := Order{ID: "o-1", CustomerName: "Ada", Amount: 99, Status: "notified", CreatedAt: time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)}
	got, err := scanOrder(fakeScanner{order: want})
	if err != nil || got != want {
		t.Fatalf("scanOrder = (%#v, %v), want (%#v, nil)", got, err, want)
	}
	wantErr := errors.New("scan failed")
	if _, err := scanOrder(fakeScanner{err: wantErr}); !errors.Is(err, wantErr) {
		t.Fatalf("scanOrder err = %v, want %v", err, wantErr)
	}
}
