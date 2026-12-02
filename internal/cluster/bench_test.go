package cluster

import (
	"context"
	"testing"
)

// BenchmarkPut and BenchmarkGet measure end-to-end throughput of a 64 MiB
// file on a 4-node loopback cluster with 3x replication and 4 MiB chunks.
// Every write is fsynced on three nodes; every read is checksum-verified.

const benchSize = 64 << 20

func benchCluster(b *testing.B) *testCluster {
	opts := defaults()
	opts.chunkSize = 4 << 20
	return newCluster(b, opts)
}

func BenchmarkPut(b *testing.B) {
	c := benchCluster(b)
	data := randomBytes(benchSize)
	b.SetBytes(benchSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.client.Put(context.Background(), "bench", bytesAt(data), benchSize, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	c := benchCluster(b)
	data := randomBytes(benchSize)
	c.put(b, "bench", data, false)
	m := &memFile{buf: make([]byte, benchSize)}
	b.SetBytes(benchSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.client.Get(context.Background(), "bench", m); err != nil {
			b.Fatal(err)
		}
	}
}
