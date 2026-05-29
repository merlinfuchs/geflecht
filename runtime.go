package geflecht

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/cyrusaf/ctxlog"
	"github.com/knadh/koanf/v2"
	"github.com/merlinfuchs/xen/geflecht/broker"
	"github.com/merlinfuchs/xen/geflecht/config"
	"github.com/merlinfuchs/xen/geflecht/database"
	"golang.org/x/sync/errgroup"
)

type Runtime struct {
	cfg RuntimeConfig

	logger   *slog.Logger
	registry *Registry

	broker   broker.Broker
	services []UntypedService
}

func NewRuntime(ctx context.Context, opts ...RuntimeOpt) (*Runtime, error) {
	cfg := RuntimeConfig{
		registry: NewRegistry(),
	}
	for _, opt := range opts {
		if err := opt(&cfg); err != nil {
			return nil, fmt.Errorf("failed to apply option: %v", err)
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("failed to validate config: %v", err)
	}
	r := &Runtime{
		cfg:      cfg,
		logger:   cfg.logger,
		registry: cfg.registry,
		broker:   cfg.broker,
	}

	if err := r.initServices(ctx); err != nil {
		return nil, fmt.Errorf("failed to initialize services: %v", err)
	}

	return r, nil
}

func (r *Runtime) initServices(ctx context.Context) error {
	for _, serviceID := range r.cfg.enabledServices {
		metadata, factory, ok := r.registry.Get(serviceID)
		if !ok {
			return fmt.Errorf("service factory not found: %s", serviceID)
		}

		env := runtimeEnv{
			registry: r.registry,
			broker:   r.broker,
			databaseFactory: func(def database.Definition) (database.Connection, error) {
				r.registry.RegisterDatabase(serviceID, def)
				return r.cfg.databaseFactory(ctx, metadata, def)
			},
		}

		service, err := factory(&env)
		if err != nil {
			return fmt.Errorf("failed to create service: %v", err)
		}

		r.services = append(r.services, service)
	}

	for _, dependency := range r.registry.brokerDependencies {
		dependency.SetBroker(r.broker)
	}

	return nil
}

func (r *Runtime) getServiceConfig(service UntypedService) (*koanf.Koanf, error) {
	res := r.cfg.serviceConfig.Copy()
	if err := res.Merge(r.cfg.serviceConfig.Cut(fmt.Sprintf("service.%s", service.ID()))); err != nil {
		return nil, fmt.Errorf("failed to merge global config into service config: %v", err)
	}

	cfg, err := config.ApplyDefaultsFromStruct(res, service.DefaultConfig())
	if err != nil {
		return nil, fmt.Errorf("failed to apply defaults: %v", err)
	}

	return cfg, nil
}

func (r *Runtime) ValidateConfig() error {
	for _, service := range r.services {
		serviceConfig, err := r.getServiceConfig(service)
		if err != nil {
			return fmt.Errorf("failed to get service config: %v", err)
		}

		if err := service.ValidateConfig(serviceConfig); err != nil {
			return fmt.Errorf("failed to validate service config: %v", err)
		}
	}
	return nil
}

func (r *Runtime) Start(ctx context.Context) error {
	errg := errgroup.Group{}

	for _, dependency := range r.registry.brokerDependencies {
		errg.Go(func() error {
			return dependency.Init(ctx)
		})
	}

	for _, service := range r.services {
		serverFactory, err := getServerFactory(r.registry, service.ID())
		if err != nil {
			return fmt.Errorf("failed to get server: %v", err)
		}

		server := serverFactory(service.Service())

		errg.Go(func() error {
			err := r.broker.Provide(ctx, server)
			if err != nil {
				return fmt.Errorf("failed to provide service: %v", err)
			}

			serviceConfig, err := r.getServiceConfig(service)
			if err != nil {
				return fmt.Errorf("failed to get service config: %v", err)
			}

			serviceCtx := ctxlog.WithAttrs(ctx, slog.String("service", string(service.ID())))
			r.logger.InfoContext(ctx, "Starting service", "service", service.ID())
			if err := service.Start(serviceCtx, serviceConfig); err != nil {
				return fmt.Errorf("failed to start service: %s: %v", service.ID(), err)
			}

			return nil
		})
	}

	if err := errg.Wait(); err != nil {
		return fmt.Errorf("failed to start services: %v", err)
	}

	for _, provider := range r.registry.providers {
		errg.Go(func() error {
			r.logger.InfoContext(ctx, "Starting provider", "provider", fmt.Sprintf("%T", provider))
			return provider.Start(ctx)
		})
	}

	return errg.Wait()
}

func (r *Runtime) Stop(ctx context.Context) error {
	errg := errgroup.Group{}

	for _, service := range r.services {
		errg.Go(func() error {
			r.logger.InfoContext(ctx, "Stopping service", "service", service.ID())

			if err := service.Stop(ctx); err != nil {
				return fmt.Errorf("failed to stop service: %s: %v", service.ID(), err)
			}

			return nil
		})
	}

	if err := errg.Wait(); err != nil {
		return fmt.Errorf("failed to stop services: %v", err)
	}

	for _, provider := range r.registry.providers {
		errg.Go(func() error {
			r.logger.InfoContext(ctx, "Stopping provider", "provider", fmt.Sprintf("%T", provider))
			return provider.Stop(ctx)
		})
	}

	return errg.Wait()
}

func (r *Runtime) Migrate(ctx context.Context, db database.DatabaseType) error {
	for _, serviceID := range r.cfg.enabledServices {
		ctx = ctxlog.WithAttrs(ctx, slog.String("service", string(serviceID)))

		metadata, _, ok := r.registry.Get(serviceID)
		if !ok {
			return fmt.Errorf("service factory not found: %s", serviceID)
		}

		for _, dbDef := range r.registry.GetDatabases(serviceID) {
			if dbDef.DatabaseType() != db {
				continue
			}

			conn, err := r.cfg.databaseFactory(ctx, metadata, dbDef)
			if err != nil {
				return fmt.Errorf("failed to create database: %v", err)
			}

			slog.InfoContext(ctx, "Migrating database", "database", dbDef.DatabaseType())

			switch c := conn.(type) {
			case database.PostgresConnection:
				if err := c.Migrate(ctx, dbDef.(database.PostgresDef)); err != nil {
					return fmt.Errorf("failed to migrate database: %v", err)
				}
			case database.S3Connection:
				if err := c.Migrate(ctx, dbDef.(database.S3Def)); err != nil {
					return fmt.Errorf("failed to migrate database: %v", err)
				}
			case database.ClickhouseConnection:
				if err := c.Migrate(ctx, dbDef.(database.ClickhouseDef)); err != nil {
					return fmt.Errorf("failed to migrate database: %v", err)
				}
			default:
				return fmt.Errorf("unsupported database type: %s", dbDef.DatabaseType())
			}
		}
	}

	return nil
}

type ServiceFactory[S any] func(env RuntimeEnv) (S, error)

func Register[C ServiceConfig, M any, S Service[C, M]](r *Runtime, factory ServiceFactory[S]) error {
	register(r.registry, factory)
	return nil
}

type Provider interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}
