// Package phasetrace lets the registry benchmark observe Update boundaries.
package phasetrace

import "context"

type key struct{}

func With(ctx context.Context, observe func(string)) context.Context {
	return context.WithValue(ctx, key{}, observe)
}

func Set(ctx context.Context, name string) {
	if observe, ok := ctx.Value(key{}).(func(string)); ok {
		observe(name)
	}
}
