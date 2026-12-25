package statefun

import "testing"

func TestRuntimeConfigStreamLimits(t *testing.T) {
	tests := []struct {
		name       string
		streamType StreamType
		limits     func(*RuntimeConfig) (msgs, bytes int64)
	}{
		{"function", StreamTypeFunction, func(c *RuntimeConfig) (int64, int64) { return c.ftStreamMaxMsgs, c.ftStreamMaxBytes }},
		{"system", StreamTypeSystem, func(c *RuntimeConfig) (int64, int64) { return c.sysStreamMaxMsgs, c.sysStreamMaxBytes }},
		{"kv", StreamTypeKV, func(c *RuntimeConfig) (int64, int64) { return c.kvStreamMaxMsgs, c.kvStreamMaxBytes }},
		{"trace", StreamTypeTrace, func(c *RuntimeConfig) (int64, int64) { return c.traceStreamMaxMsgs, c.traceStreamMaxBytes }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const wantMsgs, wantBytes = int64(123), int64(456)

			// Set bytes first so that a messages setter touching the bytes field is caught.
			c := NewRuntimeConfig().
				SetStreamMaxBytes(tt.streamType, wantBytes).
				SetStreamMaxMessages(tt.streamType, wantMsgs)

			if msgs, bytes := tt.limits(c); msgs != wantMsgs || bytes != wantBytes {
				t.Fatalf("limits = (msgs %d, bytes %d), want (msgs %d, bytes %d)", msgs, bytes, wantMsgs, wantBytes)
			}
		})
	}
}
