// Package natstest provides startup helpers for tests with containerized NATS.
package natstest

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

// ConnectTimeout bounds all attempts to reach a newly started broker.
const ConnectTimeout = 30 * time.Second

// Connect waits for the NATS handshake through Docker's published port.
// The broker can log readiness and TCP can accept a connection before the
// client receives INFO or PONG. Only initial connections are retried.
func Connect(ctx context.Context, url string, opts ...nats.Option) (*nats.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, ConnectTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// nats.Connect is synchronous and may try several cluster addresses.
	// Keep one attempt in flight and close any connection that arrives late.
	type result struct {
		nc  *nats.Conn
		err error
	}
	results := make(chan result)
	go func() {
		for ctx.Err() == nil {
			nc, err := nats.Connect(url, opts...)
			select {
			case results <- result{nc, err}:
				if err == nil {
					return
				}
			case <-ctx.Done():
				if nc != nil {
					nc.Close()
				}
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()

	var lastErr error
	for {
		select {
		case r := <-results:
			if r.err == nil {
				return r.nc, nil
			}
			lastErr = r.err
		case <-ctx.Done():
			if lastErr == nil {
				return nil, fmt.Errorf("waiting for NATS handshake: %w", ctx.Err())
			}
			return nil, fmt.Errorf("waiting for NATS handshake: %w (last connection error: %w)", ctx.Err(), lastErr)
		}
	}
}
