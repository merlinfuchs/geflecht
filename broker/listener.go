package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/merlinfuchs/xen/geflecht/event"
)

type Message[EVENT event.Event] interface {
	Data() EVENT
	Nack(delay time.Duration) error
	Ack() error
}

type GenericMessage struct {
	Data json.RawMessage
	Nack func(delay time.Duration) error
	Ack  func() error
}

type GenericHandler interface {
	HandleMessage(ctx context.Context, msg *GenericMessage)
}

type genericHandler[EVENT event.Event] struct {
	inner event.Handler[EVENT]
}

func (l *genericHandler[EVENT]) HandleMessage(ctx context.Context, msg *GenericMessage) {
	var d EVENT
	if err := json.Unmarshal(msg.Data, &d); err != nil {
		slog.ErrorContext(ctx,
			"Failed to unmarshal message data into",
			slog.String("type", fmt.Sprintf("%T", d)),
			slog.String("error", err.Error()),
		)
		if err := msg.Nack(1 * time.Second); err != nil {
			slog.ErrorContext(ctx, "Failed to nack message", slog.String("error", err.Error()))
		}
		return
	}

	if err := l.inner.HandleEvent(ctx, d); err != nil {
		var nackErr *event.ErrorNack
		if errors.As(err, &nackErr) {
			if err := msg.Nack(nackErr.Delay); err != nil {
				slog.ErrorContext(ctx, "Failed to nack message", slog.String("error", err.Error()))
			}
			return
		}

		slog.ErrorContext(ctx, "Failed to handle event", slog.String("error", err.Error()))
		if err := msg.Nack(1 * time.Second); err != nil {
			slog.ErrorContext(ctx, "Failed to nack message", slog.String("error", err.Error()))
		}
	}

	if err := msg.Ack(); err != nil {
		slog.ErrorContext(ctx, "Failed to ack message", slog.String("error", err.Error()))
	}
}

func Listen[EVENT event.Event](ctx context.Context, broker Broker, handler event.Handler[EVENT], opts ...event.ListenOpt) error {
	var e EVENT

	return broker.Listen(ctx, e.StreamName(), &genericHandler[EVENT]{inner: handler}, opts...)
}
