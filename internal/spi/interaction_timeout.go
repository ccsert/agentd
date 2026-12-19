package spi

import "context"

type interactionTimeoutKey struct{}

// WithInteractionTimeout marks the watchdog's synthetic negative answer.
// The call remains live so the driver can cancel the native request.
func WithInteractionTimeout(ctx context.Context) context.Context {
	return context.WithValue(ctx, interactionTimeoutKey{}, true)
}

// InteractionTimedOut distinguishes an expired request from a host decision.
func InteractionTimedOut(ctx context.Context) bool {
	expired, _ := ctx.Value(interactionTimeoutKey{}).(bool)
	return expired
}
