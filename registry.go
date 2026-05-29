package geflecht

import (
	"context"
	"fmt"

	"github.com/knadh/koanf/v2"
	"github.com/merlinfuchs/xen/geflecht/broker"
	"github.com/merlinfuchs/xen/geflecht/config"
	"github.com/merlinfuchs/xen/geflecht/database"
)

type Registry struct {
	services           map[ServiceID]serviceEntry
	databases          map[ServiceID][]database.Definition
	providers          []Provider
	brokerDependencies []BrokerDependency
}

func NewRegistry() *Registry {
	return &Registry{
		services:  make(map[ServiceID]serviceEntry),
		databases: make(map[ServiceID][]database.Definition),
	}
}

func (r *Registry) Get(id ServiceID) (ServiceMetadata, UntypedServiceFactory, bool) {
	entry, ok := r.services[id]
	return entry.metadata, entry.factory, ok
}

func (r *Registry) RegisterDatabase(serviceID ServiceID, def database.Definition) {
	r.databases[serviceID] = append(r.databases[serviceID], def)
}

func (r *Registry) GetDatabases(serviceID ServiceID) []database.Definition {
	return r.databases[serviceID]
}

func register[C ServiceConfig, M any, S Service[C, M]](registry *Registry, factory ServiceFactory[S]) {
	var s S
	registry.services[s.ID()] = serviceEntry{
		metadata: s,
		factory: func(env RuntimeEnv) (UntypedService, error) {
			s, err := factory(env)
			if err != nil {
				return nil, err
			}
			return &registeredService[C, M]{
				service: s,
			}, nil
		},
		clientFactory: s.ClientFactory(),
		serverFactory: func(impl any) broker.GenericBrokerService {
			return s.ServerFactory()(impl.(M))
		},
	}
}

func provide[P Provider](registry *Registry, provider P) {
	registry.providers = append(registry.providers, provider)
}

func getClientFactory[M any](registry *Registry) (ClientFactory[M], error) {
	for _, entry := range registry.services {
		if factory, ok := entry.clientFactory.(ClientFactory[M]); ok {
			return factory, nil
		}
	}
	return nil, fmt.Errorf("client factory not found")
}

func getServerFactory(registry *Registry, serviceID ServiceID) (UntypedServerFactory, error) {
	entry, ok := registry.services[serviceID]
	if !ok {
		return nil, fmt.Errorf("server factory not found")
	}
	return entry.serverFactory, nil
}

func getProvider[P any](registry *Registry) (P, error) {
	for _, provider := range registry.providers {
		if provider, ok := provider.(P); ok {
			return provider, nil
		}
	}
	return *new(P), fmt.Errorf("provider not found")
}

type serviceEntry struct {
	metadata      ServiceMetadata
	factory       UntypedServiceFactory
	clientFactory any
	serverFactory UntypedServerFactory
}

type UntypedServiceFactory func(env RuntimeEnv) (UntypedService, error)

type UntypedServerFactory func(impl any) broker.GenericBrokerService

type UntypedService interface {
	ServiceMetadata
	Service() any
	Start(ctx context.Context, cfg *koanf.Koanf) error
	Stop(ctx context.Context) error
	DefaultConfig() ServiceConfig
	ValidateConfig(cfg *koanf.Koanf) error
}

type registeredService[C ServiceConfig, M any] struct {
	service Service[C, M]
}

func (r *registeredService[C, M]) ID() ServiceID {
	return r.service.ID()
}

func (r *registeredService[C, M]) Name() string {
	return r.service.Name()
}

func (r *registeredService[C, M]) Description() string {
	return r.service.Description()
}

func (r *registeredService[C, M]) ClientFactory() ClientFactory[M] {
	return r.service.ClientFactory()
}

func (r *registeredService[C, M]) ServerFactory() func(impl M) broker.GenericBrokerService {
	return r.service.ServerFactory()
}

func (r *registeredService[C, M]) Start(ctx context.Context, cfg *koanf.Koanf) error {
	cfgData, err := config.Unmarshal[C](cfg)
	if err != nil {
		return fmt.Errorf("failed to unmarshal config: %v", err)
	}

	return r.service.Start(ctx, cfgData)
}

func (r *registeredService[C, M]) ValidateConfig(cfg *koanf.Koanf) error {
	_, err := config.Unmarshal[C](cfg)
	if err != nil {
		return fmt.Errorf("failed to unmarshal config: %v", err)
	}

	return err
}

func (r *registeredService[C, M]) Stop(ctx context.Context) error {
	return r.service.Stop(ctx)
}

func (r *registeredService[C, M]) DefaultConfig() ServiceConfig {
	return r.service.DefaultConfig()
}

func (r *registeredService[C, M]) Service() any {
	return r.service.(M)
}

type BrokerDependency interface {
	SetBroker(broker broker.Broker)
	Init(ctx context.Context) error
}
