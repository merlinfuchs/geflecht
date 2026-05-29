package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"github.com/merlinfuchs/xen/geflecht/errs"
	"github.com/merlinfuchs/xen/geflecht/event"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var _ Broker = (*NATSBroker)(nil)

type NATSBroker struct {
	nc *nats.Conn
	js jetstream.JetStream
}

func NewNATSBroker(url string) (*NATSBroker, error) {
	if url == "" {
		url = nats.DefaultURL
	}

	nc, err := nats.Connect(url,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
		nats.ReconnectJitter(500*time.Millisecond, 2*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				slog.Warn("NATS disconnected", slog.String("error", err.Error()))
			} else {
				slog.Warn("NATS disconnected")
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			slog.Info("NATS reconnected", slog.String("url", nc.ConnectedUrl()))
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			slog.Error("NATS connection closed", slog.Any("last_error", nc.LastError()))
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(5000))
	if err != nil {
		return nil, fmt.Errorf("failed to create JetStream context: %w", err)
	}

	// Verify JetStream is available by checking account info
	_, err = js.AccountInfo(context.Background())
	if err != nil {
		return nil, fmt.Errorf("JetStream is not available: %w (ensure NATS server is started with -js flag)", err)
	}

	broker := &NATSBroker{nc: nc, js: js}

	return broker, nil
}

func (b *NATSBroker) Connection() *nats.Conn {
	return b.nc
}

func (b *NATSBroker) JetStream() jetstream.JetStream {
	return b.js
}

func (b *NATSBroker) EnsureStream(ctx context.Context, name string, cfg event.StreamConfig) error {
	baseSubject := event.StreamBaseSubject(name)

	_, err := b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: string(name),
		Subjects: []string{
			string(baseSubject.Concat(">")), // All events for this stream
		},
		Retention: jetstream.InterestPolicy,
		MaxAge:    cfg.MaxAge,
		MaxBytes:  cfg.MaxBytes,
		MaxMsgs:   cfg.MaxMsgs,
		Discard:   jetstream.DiscardOld,
		Storage:   jetstream.FileStorage,
		Replicas:  cfg.Replicas,
	})
	if err != nil {
		return fmt.Errorf("failed to ensure stream %s: %w", name, err)
	}
	return nil
}

func (b *NATSBroker) Publish(
	ctx context.Context,
	e event.Event,
	opts ...event.PublishOpt,
) error {
	options := event.ResolveEmitOptions(opts...)

	baseSubject := event.StreamBaseSubject(e.StreamName())
	subject := string(baseSubject.Concat(e.EventSubject()))

	rawData, err := encode(e)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	if options.Async {
		_, err = b.js.PublishAsync(subject, rawData)
	} else {
		_, err = b.js.Publish(ctx, subject, rawData)
	}

	if err != nil {
		// Check if error is due to stream not existing
		if errors.Is(err, nats.ErrNoStreamResponse) {
			return fmt.Errorf("stream for subject %s does not exist or JetStream is not properly configured: %w", subject, err)
		}
		return fmt.Errorf("failed to publish event to %s: %w", subject, err)
	}

	return nil
}

func (b *NATSBroker) Listen(
	ctx context.Context,
	streamName string,
	listener GenericHandler,
	opts ...event.ListenOpt,
) error {
	options := event.ResolveListenOptions(opts...)

	var durableName string
	if options.Durable {
		durableName = options.ConsumerName
	}

	baseSubject := event.StreamBaseSubject(streamName)
	subjects := make([]string, len(options.Subjects))
	for i, subject := range options.Subjects {
		subjects[i] = string(baseSubject.Concat(subject))
	}

	consumer, err := b.js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Name:              options.ConsumerName,
		Durable:           durableName,
		FilterSubjects:    subjects,
		AckPolicy:         options.AckPolicy,
		MaxAckPending:     options.MaxAckPending,
		InactiveThreshold: options.InactiveThreshold,
	})
	if err != nil {
		return fmt.Errorf("failed to create or update consumer: %w", err)
	}

	cc, err := consumer.Consume(func(msg jetstream.Msg) {
		fn := func() {
			plain, err := decompress(msg.Data())
			if err != nil {
				slog.ErrorContext(ctx,
					"Failed to decompress message",
					slog.String("subject", msg.Subject()),
					slog.String("error", err.Error()),
				)
				_ = msg.NakWithDelay(time.Second)
				return
			}
			listener.HandleMessage(ctx, &GenericMessage{
				Data: plain,
				Nack: func(delay time.Duration) error {
					if delay == 0 {
						return msg.Nak()
					}
					return msg.NakWithDelay(delay)
				},
				Ack: func() error {
					return msg.Ack()
				},
			})
		}
		if options.Concurrent {
			go fn()
		} else {
			fn()
		}
	}, jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
		slog.ErrorContext(ctx,
			"Failed to consume message",
			slog.String("error", err.Error()),
		)
	}))
	if err != nil {
		return fmt.Errorf("failed to subscribe to %s: %w", streamName, err)
	}

	go func() {
		<-ctx.Done()
		cc.Stop()
	}()

	return nil
}

func (b *NATSBroker) Request(
	ctx context.Context,
	serviceID string,
	method string,
	request any,
	opts ...RequestOption,
) (Response, error) {
	subject := fmt.Sprintf("service.%s.%s", serviceID, method)

	options := &RequestOptions{
		Timeout: 5 * time.Second,
	}
	for _, opt := range opts {
		opt(options)
	}

	rawRequest, err := encode(request)
	if err != nil {
		return Response{
			Success: false,
			Error:   &errs.Error{Message: err.Error(), Code: errs.ErrorCodeInternal},
			Data:    nil,
		}, err
	}

	response, err := b.nc.Request(subject, rawRequest, options.Timeout)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			return Response{
				Success: false,
				Error:   &errs.Error{Message: err.Error(), Code: errs.ErrorCodeServiceUnavailable},
				Data:    nil,
			}, ErrServiceUnavailable
		}
		if errors.Is(err, nats.ErrTimeout) {
			return Response{
				Success: false,
				Error:   &errs.Error{Message: err.Error(), Code: errs.ErrorCodeTimeout},
				Data:    nil,
			}, ErrTimeout
		}
		return Response{
			Success: false,
			Error:   &errs.Error{Message: err.Error(), Code: errs.ErrorCodeInternal},
			Data:    nil,
		}, err
	}

	var resp Response
	err = decode(response.Data, &resp)
	if err != nil {
		return Response{
			Success: false,
			Error:   &errs.Error{Message: err.Error(), Code: errs.ErrorCodeInternal},
			Data:    nil,
		}, err
	}

	return resp, nil
}

func (b *NATSBroker) Provide(ctx context.Context, svc GenericBrokerService) error {
	subject := fmt.Sprintf("service.%s.>", svc.ID())
	queue := svc.ID()

	sub, err := b.nc.QueueSubscribe(subject, queue, func(msg *nats.Msg) {
		go b.handleRequest(ctx, svc, msg)
	})
	if err != nil {
		return fmt.Errorf("failed to subscribe to %s: %w", subject, err)
	}

	go func() {
		<-ctx.Done()
		err := sub.Unsubscribe()
		if err != nil {
			slog.ErrorContext(ctx, "failed to unsubscribe from %s: %s", subject, err.Error())
		}
	}()

	return nil
}

func (b *NATSBroker) handleRequest(ctx context.Context, svc GenericBrokerService, msg *nats.Msg) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Println("panic: ", r, "\n", string(debug.Stack()))
			resp := Response{
				Success: false,
				Error: &errs.Error{
					Code:    errs.ErrorCodePanic,
					Message: fmt.Sprintf("panic: %v", r),
				},
				Data: nil,
			}
			rawResp, _ := json.Marshal(resp)
			_ = msg.Respond(rawResp)
		}
	}()

	method := strings.SplitN(msg.Subject, ".", 3)[2]
	plainReq, err := decompress(msg.Data)
	if err != nil {
		slog.ErrorContext(ctx,
			"Failed to decompress request",
			slog.String("subject", msg.Subject),
			slog.String("error", err.Error()),
		)
		return
	}
	data, err := svc.HandleRequest(ctx, method, plainReq)

	var resp Response
	if err == nil {
		rawData, err := json.Marshal(data)
		if err != nil {
			slog.ErrorContext(ctx,
				"Failed to marshal response",
				slog.String("subject", msg.Subject),
				slog.String("error", err.Error()),
			)
			resp = Response{
				Success: false,
				Error: &errs.Error{
					Code:    errs.ErrorCodeInternal,
					Message: err.Error(),
				},
				Data: nil,
			}
		} else {
			resp = Response{
				Success: true,
				Error:   nil,
				Data:    rawData,
			}
		}
	} else {
		var sErr *errs.Error
		if errors.As(err, &sErr) {
			resp = Response{
				Success: false,
				Error:   sErr,
				Data:    nil,
			}
		} else {
			slog.ErrorContext(ctx,
				"Internal error in service",
				slog.String("service_id", svc.ID()),
				slog.String("subject", msg.Subject),
				slog.String("method", method),
				slog.String("data", string(plainReq)),
				slog.String("error", err.Error()),
			)
			resp = Response{
				Success: false,
				Error: &errs.Error{
					Code:    errs.GetErrorCode(err),
					Message: err.Error(),
				},
				Data: nil,
			}
		}
	}

	rawResp, err := encode(resp)
	if err != nil {
		slog.ErrorContext(ctx,
			"Failed to marshal response",
			slog.String("subject", msg.Subject),
			slog.String("error", err.Error()),
		)
		return
	}

	err = msg.Respond(rawResp)
	if err != nil {
		slog.ErrorContext(ctx,
			"Failed to respond to request",
			slog.String("subject", msg.Subject),
			slog.String("error", err.Error()),
		)
	}
}

func (b *NATSBroker) Close(ctx context.Context) error {
	err := b.nc.Drain()
	if err != nil {
		return fmt.Errorf("failed to drain NATS connection: %w", err)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.js.PublishAsyncComplete():
		return nil
	}
}
