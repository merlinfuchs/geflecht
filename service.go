package geflecht

import (
	"context"

	"github.com/merlinfuchs/xen/geflecht/broker"
)

type ServiceID string

type ServiceConfig interface {
	Validate() error
}

type ServiceMetadata interface {
	ID() ServiceID
	Name() string
	Description() string
}

type ClientFactory[M any] func(broker broker.Broker) M

type ServerFactory[M any] func(impl M) broker.GenericBrokerService

type Service[C ServiceConfig, M any] interface {
	ServiceMetadata
	DefaultConfig() C

	// TODO: Make these optional as a separate interface?
	ClientFactory() ClientFactory[M]
	ServerFactory() ServerFactory[M]

	Start(ctx context.Context, cfg C) error
	Stop(ctx context.Context) error
}
