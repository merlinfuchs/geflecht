package geflecht

import (
	"context"
	"errors"
	"log/slog"

	"github.com/knadh/koanf/v2"
	"github.com/merlinfuchs/xen/geflecht/broker"
	"github.com/merlinfuchs/xen/geflecht/database"
)

type RuntimeConfig struct {
	logger          *slog.Logger
	enabledServices []ServiceID
	serviceConfig   *koanf.Koanf

	broker          broker.Broker
	databaseFactory DatabaseFactory

	registry *Registry
}

func (c RuntimeConfig) Validate() error {
	if c.broker == nil {
		return errors.New("broker is required")
	}
	if c.databaseFactory == nil {
		return errors.New("database factory is required")
	}
	return nil
}

type RuntimeOpt func(cfg *RuntimeConfig) error

func WithLogger(logger *slog.Logger) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.logger = logger
		return nil
	}
}

func WithEnabledServices(services []ServiceID) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.enabledServices = services
		return nil
	}
}

func WithServiceConfig(config *koanf.Koanf) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.serviceConfig = config
		return nil
	}
}

func WithEnabledService(service ServiceID) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.enabledServices = append(cfg.enabledServices, service)
		return nil
	}
}

func WithBroker(broker broker.Broker) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.broker = broker
		return nil
	}
}

type DatabaseFactory func(ctx context.Context, s ServiceMetadata, def database.Definition) (database.Connection, error)

func WithDatabaseFactory(provider DatabaseFactory) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		cfg.databaseFactory = provider
		return nil
	}
}

func WithProvider[P Provider](provider P) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		provide(cfg.registry, provider)
		return nil
	}
}

func WithService[C ServiceConfig, M any, S Service[C, M]](factory ServiceFactory[S]) RuntimeOpt {
	return func(cfg *RuntimeConfig) error {
		register(cfg.registry, factory)
		return nil
	}
}
