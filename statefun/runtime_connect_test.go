package statefun

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNATSConnectError_Runtime(t *testing.T) {
	const child = "SDK_TEST_NATS_CONNECT_CHILD"
	if os.Getenv(child) == "1" {
		t.Setenv("RETRIES_NATS_CONNECT", "2")
		const servers = "nats://token-marker@127.0.0.1:4222,nats://login-marker:password-marker@127.0.0.1:invalid"
		_, err := NewRuntime(*NewRuntimeConfigSimple(servers, "test"))
		require.ErrorContains(t, err, "invalid port")
		require.NotContains(t, err.Error(), "marker")
		return
	}

	// Capture the real logger's stdout and stderr without changing global logging
	// options for other tests or background goroutines.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNATSConnectError_Runtime$")
	cmd.Env = append(os.Environ(), child+"=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "Can't connect to NATS at attempt 1/2")
	require.Contains(t, string(output), "invalid port")
	require.NotContains(t, string(output), "marker")
}
