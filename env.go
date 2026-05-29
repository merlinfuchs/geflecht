package geflecht

import (
	"fmt"

	"github.com/merlinfuchs/xen/geflecht/broker"
	"github.com/merlinfuchs/xen/geflecht/database"
	"github.com/merlinfuchs/xen/geflecht/event"
)

type runtimeEnv struct {
	registry        *Registry
	broker          broker.Broker
	databaseFactory func(def database.Definition) (database.Connection, error)
}

func (e *runtimeEnv) Registry() *Registry {
	return e.registry
}

func (e *runtimeEnv) Database(def database.Definition) (database.Connection, error) {
	db, err := e.databaseFactory(def)
	if err != nil {
		return nil, fmt.Errorf("failed to get database: %v", err)
	}
	return db, nil
}

func (e *runtimeEnv) Broker() broker.Broker {
	return e.broker
}

func (e *runtimeEnv) AddBrokerDependency(dependency BrokerDependency) {
	e.registry.brokerDependencies = append(e.registry.brokerDependencies, dependency)
}

type RuntimeEnv interface {
	Registry() *Registry
	Broker() broker.Broker
	Database(def database.Definition) (database.Connection, error)
	AddBrokerDependency(dependency BrokerDependency)
}

func Database[DB database.Database[CONN, DEF, CLIENT], CONN database.Connection, DEF database.Definition, CLIENT any](env RuntimeEnv) (CLIENT, error) {
	var client CLIENT
	var db DB

	c, err := env.Database(db.Definition())
	if err != nil {
		return client, fmt.Errorf("failed to get database: %v", err)
	}

	return db.Client(c.(CONN)), nil
}

func Client[M any](env RuntimeEnv) (M, error) {
	factory, err := getClientFactory[M](env.Registry())
	if err != nil {
		return *new(M), fmt.Errorf("failed to get client factory: %v", err)
	}

	return factory(env.Broker()), nil
}

func Resolve[M any](env RuntimeEnv) (M, error) {
	provider, err := getProvider[M](env.Registry())
	if err != nil {
		return *new(M), fmt.Errorf("failed to get client factory: %v", err)
	}

	return provider, nil
}

func Listens[E event.Event](env RuntimeEnv) (event.Listener[E], error) {
	listener := &listener[E]{}
	env.AddBrokerDependency(listener)
	return listener, nil
}

func Emits[E event.Event](env RuntimeEnv) (event.Emitter[E], error) {
	emitter := &emitter[E]{}
	env.AddBrokerDependency(emitter)
	return emitter, nil
}
