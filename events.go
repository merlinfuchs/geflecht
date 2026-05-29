package geflecht

import (
	"context"

	"github.com/merlinfuchs/xen/geflecht/broker"
	"github.com/merlinfuchs/xen/geflecht/event"
)

type listener[E event.Event] struct {
	broker broker.Broker
}

func (l *listener[E]) SetBroker(broker broker.Broker) {
	l.broker = broker
}

func (l *listener[E]) Init(ctx context.Context) error {
	var e E
	return l.broker.EnsureStream(ctx, e.StreamName(), e.StreamConfig())
}

func (l *listener[E]) Listen(ctx context.Context, handler event.Handler[E], opts ...event.ListenOpt) error {
	return broker.Listen(ctx, l.broker, handler, opts...)
}

type emitter[E event.Event] struct {
	broker broker.Broker
}

func (e *emitter[E]) SetBroker(broker broker.Broker) {
	e.broker = broker
}

func (e *emitter[E]) Init(ctx context.Context) error {
	var ev E
	return e.broker.EnsureStream(ctx, ev.StreamName(), ev.StreamConfig())
}

func (e *emitter[E]) Publish(ctx context.Context, event E, opts ...event.PublishOpt) error {
	return e.broker.Publish(ctx, event, opts...)
}
