package event

import "context"

type EmitOptions struct {
	Async bool
}

type PublishOpt func(*EmitOptions)

func WithAsync(async bool) PublishOpt {
	return func(o *EmitOptions) {
		o.Async = async
	}
}

func ResolveEmitOptions(opts ...PublishOpt) *EmitOptions {
	options := &EmitOptions{
		Async: true,
	}
	for _, opt := range opts {
		opt(options)
	}
	return options
}

type Emitter[E Event] interface {
	Publish(ctx context.Context, event E, opts ...PublishOpt) error
}
