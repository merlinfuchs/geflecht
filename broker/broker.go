package broker

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/merlinfuchs/xen/geflecht/errs"
	"github.com/merlinfuchs/xen/geflecht/event"
)

var (
	ErrServiceUnavailable = errors.New("service unavailable")
	ErrTimeout            = errors.New("timeout")
)

type Broker interface {
	Publish(ctx context.Context, event event.Event, opts ...event.PublishOpt) error
	Listen(ctx context.Context, streamName string, listener GenericHandler, opts ...event.ListenOpt) error
	Request(ctx context.Context, serviceID string, method string, request any, opts ...RequestOption) (Response, error)
	Provide(ctx context.Context, svc GenericBrokerService) error
	EnsureStream(ctx context.Context, name string, cfg event.StreamConfig) error
}

type Response struct {
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   *errs.Error     `json:"error"`
}

type GenericBrokerService interface {
	ID() string
	HandleRequest(ctx context.Context, method string, request json.RawMessage) (json.RawMessage, error)
}
