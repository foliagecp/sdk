package natstest

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

type brokerFunc func() (net.Conn, error)

func (f brokerFunc) InProcessConn() (net.Conn, error) { return f() }

func serveHandshake(server net.Conn) {
	defer server.Close()
	io.WriteString(server, "INFO {}\r\n")
	in := bufio.NewReader(server)
	in.ReadString('\n') // CONNECT
	in.ReadString('\n') // PING
	io.WriteString(server, "PONG\r\n")
	io.Copy(io.Discard, in)
}

func TestConnectRetriesStalledHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		broker := brokerFunc(func() (net.Conn, error) {
			attempts++
			client, server := net.Pipe()
			if attempts == 1 {
				// Accept the connection but never send INFO, as on a stalled port.
				go func() {
					defer server.Close()
					io.Copy(io.Discard, server)
				}()
			} else {
				go serveHandshake(server)
			}
			return client, nil
		})
		nc, err := Connect(t.Context(), nats.DefaultURL, nats.InProcessServer(broker))
		require.NoError(t, err)
		defer nc.Close()
		require.True(t, nc.IsConnected())
		require.Equal(t, 2, attempts)
	})
}

func TestConnectStopsAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := brokerFunc(func() (net.Conn, error) { return nil, nats.ErrNoServers })
		start := time.Now()
		nc, err := Connect(t.Context(), nats.DefaultURL, nats.InProcessServer(broker))
		require.Nil(t, nc)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, nats.ErrNoServers)
		require.Equal(t, 30*time.Second, time.Since(start))
	})
}

func TestConnectHonorsEarlierDeadlineDuringHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		closed := make(chan struct{})
		broker := brokerFunc(func() (net.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer close(closed)
				// Finish after the caller's deadline but within the NATS timeout.
				time.Sleep(1500 * time.Millisecond)
				serveHandshake(server)
			}()
			return client, nil
		})
		start := time.Now()
		nc, err := Connect(ctx, nats.DefaultURL, nats.InProcessServer(broker))
		require.Nil(t, nc)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, time.Second, time.Since(start))
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatal("late connection was left open")
		}
	})
}
