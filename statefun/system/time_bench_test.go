package system

import "testing"

// GetCurrentTimeNs stamps every graph operation and every cache write.
func BenchmarkGetCurrentTimeNs(b *testing.B) {
	b.Run("Serial", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = GetCurrentTimeNs()
		}
	})
	b.Run("Parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_ = GetCurrentTimeNs()
			}
		})
	})
}
