// Package testbroker starts a disposable JetStream broker for statefun tests.
package testbroker

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/foliagecp/sdk/internal/natstest"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Start returns the mapped URL and the first successful connection.
// The connection is closed before the broker is removed at test cleanup.
func Start(t *testing.T) (string, *nats.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	broker, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "nats:2.12.4",
			ExposedPorts: []string{"4222/tcp"},
			Cmd:          []string{"-js"},
			WaitingFor:   wait.ForLog("Server is ready").WithStartupTimeout(30 * time.Second),
		},
		Started: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := broker.Terminate(cleanup); err != nil {
			t.Errorf("stop test broker: %v", err)
		}
	})
	host, err := broker.Host(ctx)
	require.NoError(t, err)
	port, err := broker.MappedPort(ctx, "4222/tcp")
	require.NoError(t, err)
	url := "nats://" + net.JoinHostPort(host, port.Port())
	nc, err := natstest.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return url, nc
}
