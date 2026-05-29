package broker

import (
	"context"
	"encoding/json"
	"fmt"
)

// Client helpers

func Request[I, O any](ctx context.Context, b Broker, serviceID, method string, input I) (O, error) {
	resp, err := b.Request(ctx, serviceID, method, input)
	if err != nil {
		return *new(O), err
	}
	if resp.Error != nil {
		return *new(O), resp.Error
	}
	var output O
	if err := json.Unmarshal(resp.Data, &output); err != nil {
		return *new(O), fmt.Errorf("unmarshal response: %w", err)
	}
	return output, nil
}

func Send[I any](ctx context.Context, b Broker, serviceID, method string, input I) error {
	resp, err := b.Request(ctx, serviceID, method, input)
	if err != nil {
		return err
	}
	if resp.Error != nil {
		return resp.Error
	}
	return nil
}

func Fetch[O any](ctx context.Context, b Broker, serviceID, method string) (O, error) {
	resp, err := b.Request(ctx, serviceID, method, json.RawMessage("null"))
	if err != nil {
		return *new(O), err
	}
	if resp.Error != nil {
		return *new(O), resp.Error
	}
	var output O
	if err := json.Unmarshal(resp.Data, &output); err != nil {
		return *new(O), fmt.Errorf("unmarshal response: %w", err)
	}
	return output, nil
}

func Notify(ctx context.Context, b Broker, serviceID, method string) error {
	resp, err := b.Request(ctx, serviceID, method, json.RawMessage("null"))
	if err != nil {
		return err
	}
	if resp.Error != nil {
		return resp.Error
	}
	return nil
}

// Server helpers

func Dispatch[I, O any](ctx context.Context, request json.RawMessage, fn func(context.Context, I) (O, error)) (json.RawMessage, error) {
	var input I
	if err := json.Unmarshal(request, &input); err != nil {
		return nil, fmt.Errorf("unmarshal request: %w", err)
	}
	output, err := fn(ctx, input)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(output)
	if err != nil {
		return nil, fmt.Errorf("marshal response: %w", err)
	}
	return data, nil
}

func DispatchSend[I any](ctx context.Context, request json.RawMessage, fn func(context.Context, I) error) (json.RawMessage, error) {
	var input I
	if err := json.Unmarshal(request, &input); err != nil {
		return nil, fmt.Errorf("unmarshal request: %w", err)
	}
	return nil, fn(ctx, input)
}

func DispatchFetch[O any](ctx context.Context, fn func(context.Context) (O, error)) (json.RawMessage, error) {
	output, err := fn(ctx)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(output)
	if err != nil {
		return nil, fmt.Errorf("marshal response: %w", err)
	}
	return data, nil
}

func DispatchNotify(ctx context.Context, fn func(context.Context) error) (json.RawMessage, error) {
	return nil, fn(ctx)
}
