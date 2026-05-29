# geflecht

A Go framework for building microservices that can run as a single binary or as independent processes — without changing the service code.

## Core concept

Most microservice frameworks ask services to configure their own transport, know their broker URLs, and import client SDKs directly. Geflecht inverts this: services declare *what* they need, and a single composition root in `main.go` decides *how* those needs are fulfilled.

A service that needs a client for another service calls `geflecht.Client[payment.Service](env)`. It gets back a typed client. Whether that client talks over NATS to a process on another machine, or eventually runs in the same process via a direct call, is not the service's concern. The same is true for databases and event streams — services declare the shape of what they need, the runtime provides it.

This keeps service code free of infrastructure concerns and makes deployment topology a `main.go` decision rather than a code decision.

## Concepts

**Service** — a unit of functionality that implements a typed interface. Each service has a config type, a business logic interface, and factory functions for creating broker clients and servers.

**Broker** — the message transport layer. Currently backed by NATS JetStream. Handles both request/reply (for service calls) and persistent event streams.

**Composition root** — the `main.go` of your server binary. The only place that knows which services are enabled, how databases are connected, and how dependencies are wired together.

**RuntimeEnv** — the dependency injection surface passed to service factories. Services use it to acquire databases, clients, and event streams.

## Defining a service

A service has three parts: the interface, the implementation, and the database definition.

**1. Define the service interface** (`payment/service.go`):

```go
package payment

import "context"

const ServiceID geflecht.ServiceID = "payment"

type Service interface {
    CreateCharge(ctx context.Context, input CreateChargeInput) (CreateChargeOutput, error)
    GetCharge(ctx context.Context, input GetChargeInput) (GetChargeOutput, error)
}
```

**2. Generate the broker client and server** using `geflecht-gen`:

```
geflecht-gen -service payment -interface Service -output broker_gen.go
```

This generates a `ServiceClient` that makes NATS requests and a `ServiceServer` that dispatches incoming requests to your implementation. You don't write transport code.

**3. Implement the service** (`payment-service/service.go`):

```go
package paymentservice

import (
    "context"

    "github.com/yourorg/yourapp/geflecht"
    "github.com/yourorg/yourapp/payment"
)

type Config struct {
    StripeKey string `config:"stripe_key" validate:"required"`
}

func (c Config) Validate() error { ... }

var _ geflecht.Service[Config, payment.Service] = (*Service)(nil)

type Service struct {
    db      *postgres.Client
    emitter event.Emitter[payment.ChargeEvent]
}

func NewService(db *postgres.Client, emitter event.Emitter[payment.ChargeEvent]) *Service {
    return &Service{db: db, emitter: emitter}
}

func (s *Service) ID() geflecht.ServiceID    { return payment.ServiceID }
func (s *Service) Name() string              { return "Payment Service" }
func (s *Service) Description() string       { return "Handles charges and billing." }
func (s *Service) DefaultConfig() Config     { return Config{} }

func (s *Service) ClientFactory() geflecht.ClientFactory[payment.Service] {
    return func(b broker.Broker) payment.Service {
        return payment.NewServiceClient(b)
    }
}

func (s *Service) ServerFactory() geflecht.ServerFactory[payment.Service] {
    return func(impl payment.Service) broker.GenericBrokerService {
        return payment.NewServiceServer(impl)
    }
}

func (s *Service) Start(ctx context.Context, cfg Config) error { ... }
func (s *Service) Stop(ctx context.Context) error              { ... }
```

**4. Declare the database** (`payment-service/database.go`):

```go
type Postgres struct{}

func (d Postgres) Definition() database.PostgresDef {
    return database.PostgresDef{MigrationFS: migrations.FS}
}

func (d Postgres) Client(pg database.PostgresConnection) *postgres.Client {
    return postgres.NewClient(pg.Connection())
}
```

## Wiring services together

All wiring happens in one place. Services don't import each other.

```go
r, err := geflecht.NewRuntime(
    ctx,
    geflecht.WithBroker(natsBroker),
    geflecht.WithDatabaseFactory(dbFactory),
    geflecht.WithEnabledServices(enabledServices),

    geflecht.WithService(func(env geflecht.RuntimeEnv) (*paymentservice.Service, error) {
        db, err := geflecht.Database[paymentservice.Postgres](env)
        if err != nil {
            return nil, err
        }

        emitter, err := geflecht.Emits[payment.ChargeEvent](env)
        if err != nil {
            return nil, err
        }

        return paymentservice.NewService(db, emitter), nil
    }),

    geflecht.WithService(func(env geflecht.RuntimeEnv) (*billingservice.Service, error) {
        db, err := geflecht.Database[billingservice.Postgres](env)
        if err != nil {
            return nil, err
        }

        // Typed client — doesn't know or care how it's routed
        paymentClient, err := geflecht.Client[payment.Service](env)
        if err != nil {
            return nil, err
        }

        chargeListener, err := geflecht.Listens[payment.ChargeEvent](env)
        if err != nil {
            return nil, err
        }

        return billingservice.NewService(db, paymentClient, chargeListener), nil
    }),
)
```

To run only specific services, pass `--service payment` at startup. The binary contains all of them; the runtime enables only what you ask for.

## Event streams

Events are typed. A service that emits events and a service that consumes them share only the event type definition — no coupling to NATS subjects or consumer configuration.

```go
// Define the event
type ChargeEvent struct {
    ChargeID string
    Amount   int64
    Currency string
}

func (e ChargeEvent) EventType() event.EventType    { return "charge.created" }
func (e ChargeEvent) EventSubject() event.Subject   { return event.Subject(e.ChargeID) }
func (e ChargeEvent) StreamName() string             { return "PAYMENT_EVENTS" }
func (e ChargeEvent) StreamConfig() event.StreamConfig {
    return event.StreamConfig{MaxAge: 7 * 24 * time.Hour}
}

// Emit
emitter.Publish(ctx, ChargeEvent{ChargeID: id, Amount: 1000, Currency: "usd"})

// Listen
listener.Listen(ctx, func(ctx context.Context, msg *event.Message[ChargeEvent]) error {
    fmt.Println("charge created:", msg.Event.ChargeID)
    return msg.Ack()
})
```

Stream creation and consumer setup are handled by the runtime. Services don't configure NATS directly.

## Opinionated decisions

**NATS JetStream is the only broker.** Request/reply and persistent event streams both go through NATS. There's a `Broker` interface, but there's currently no other implementation. If you need Kafka or RabbitMQ, you'd need to implement it.

**The composition root owns all wiring.** There's no service discovery, no auto-registration, no annotations. The `main.go` is explicit about every dependency. This makes the dependency graph readable in one place, at the cost of that file growing as services are added.

**Services can't verify their dependencies at startup.** If you call `geflecht.Client[payment.Service](env)` but don't enable the payment service, you'll get a client that fails at runtime. The framework doesn't prevent this.

**Code generation over reflection.** Client and server stubs are generated by `geflecht-gen` from your interface definition. The generated code is ordinary Go — no runtime reflection, no magic registration.

**Databases are first-class.** Postgres, S3, and Clickhouse are built in. The `DatabaseFactory` in the composition root controls connection strings and pooling; services see only a typed client.

## Tradeoffs

The pattern works well when:
- You want to run all services in one process for development and split them later
- You want service code that's completely decoupled from infrastructure
- You're comfortable with all wiring being explicit and centralized

It becomes harder when:
- You have many services — the composition root needs structure to stay navigable
- Different teams own different services — they all need to touch the same `main.go`
- You need runtime service discovery or dynamic topology changes

