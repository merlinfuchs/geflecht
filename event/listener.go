package event

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type ListenOptions struct {
	ConsumerName      string
	Durable           bool
	AckPolicy         jetstream.AckPolicy
	MaxAckPending     int
	InactiveThreshold time.Duration
	Concurrent        bool
	Subjects          []Subject
}

type ListenOpt func(*ListenOptions)

func WithConsumerName(consumerName string) ListenOpt {
	return func(o *ListenOptions) {
		o.ConsumerName = consumerName
	}
}

func WithSubjects(subjects ...Subject) ListenOpt {
	return func(o *ListenOptions) {
		o.Subjects = append(o.Subjects, subjects...)
	}
}

func WithDurable(durable bool) ListenOpt {
	return func(o *ListenOptions) {
		o.Durable = durable
	}
}

func WithAckPolicy(ackPolicy jetstream.AckPolicy) ListenOpt {
	return func(o *ListenOptions) {
		o.AckPolicy = ackPolicy
	}
}

func WithMaxAckPending(maxAckPending int) ListenOpt {
	return func(o *ListenOptions) {
		o.MaxAckPending = maxAckPending
	}
}

func WithInactiveThreshold(inactiveThreshold time.Duration) ListenOpt {
	return func(o *ListenOptions) {
		o.InactiveThreshold = inactiveThreshold
	}
}

func WithConcurrent(concurrent bool) ListenOpt {
	return func(o *ListenOptions) {
		o.Concurrent = concurrent
	}
}

func ResolveListenOptions(opts ...ListenOpt) *ListenOptions {
	options := &ListenOptions{
		AckPolicy:         jetstream.AckExplicitPolicy,
		MaxAckPending:     1000,
		InactiveThreshold: time.Minute * 15,
	}

	for _, opt := range opts {
		opt(options)
	}
	return options
}

type Listener[E Event] interface {
	Listen(ctx context.Context, handler Handler[E], opts ...ListenOpt) error
}

type ErrorNack struct {
	Delay time.Duration
}

func (e *ErrorNack) Error() string {
	return fmt.Sprintf("nack: %s", e.Delay)
}

func Nack(delay time.Duration) error {
	return &ErrorNack{Delay: delay}
}

type Handler[E Event] interface {
	HandleEvent(ctx context.Context, event E) error
}
