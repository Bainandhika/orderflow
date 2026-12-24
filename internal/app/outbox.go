package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

type EventWriter interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

func RunOutbox(ctx context.Context, repo Repository, writer EventWriter, interval time.Duration, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		events, err := repo.Pending(ctx, 10)
		if err != nil {
			log.Error("outbox poll failed", "error", err)
			continue
		}
		for _, event := range events {
			err = writer.WriteMessages(ctx, kafka.Message{Key: []byte(event.OrderID), Value: event.Payload})
			if err != nil {
				log.Error("outbox publish failed", "order_id", event.OrderID, "error", err)
				continue
			}
			if err = repo.Published(ctx, event.ID); err != nil {
				log.Error("outbox mark published failed", "order_id", event.OrderID, "error", err)
				continue
			}
			log.Info("outbox event published", "order_id", event.OrderID, "event", "order.created")
		}
	}
}
