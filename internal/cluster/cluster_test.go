package cluster

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

func randomBytes(n int) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(uint64(n), 42))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func (c *testCluster) assertReplicas(t *testing.T, name string, want int, notOn ...string) {
	t.Helper()
	fi, err := c.client.Stat(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	for i, ch := range fi.Chunks {
		if len(ch.Replicas) != want {
			t.Errorf("chunk %d: %d live replicas, want %d", i, len(ch.Replicas), want)
		}
		for _, r := range ch.Replicas {
			for _, bad := range notOn {
				if r.ID == bad {
					t.Errorf("chunk %d still reported on %s", i, bad)
				}
			}
		}
	}
}

func TestPutGetRoundTrip(t *testing.T) {
	c := newCluster(t, defaults())
	data := randomBytes(10*64<<10 + 1234) // 11 chunks, last one partial
	c.put(t, "dir/report 2026.bin", data, false)

	if got := c.get(t, "dir/report 2026.bin"); !bytes.Equal(got, data) {
		t.Fatal("downloaded bytes differ from uploaded bytes")
	}
	c.assertReplicas(t, "dir/report 2026.bin", 3)

	files, err := c.client.List(context.Background(), "dir/")
	if err != nil || len(files) != 1 || files[0].Size != int64(len(data)) {
		t.Fatalf("list = %+v, %v", files, err)
	}
	c.waitFor(t, "healthy", healthy)
}

func TestEmptyFile(t *testing.T) {
	c := newCluster(t, defaults())
	c.put(t, "empty", nil, false)
	if got := c.get(t, "empty"); len(got) != 0 {
		t.Fatalf("got %d bytes", len(got))
	}
}

func TestNamesAreNotPaths(t *testing.T) {
	// The C++ version turned names into paths, so "../x" or an absolute path
	// escaped the node directory. Here names are opaque keys.
	c := newCluster(t, defaults())
	for _, name := range []string{"../../etc/passwd", "/abs/path", "a:b,c"} {
		c.put(t, name, []byte(name), false)
		if got := c.get(t, name); string(got) != name {
			t.Fatalf("%q round trip = %q", name, got)
		}
	}
}

func TestOverwriteRequiresFlagAndCollectsOldChunks(t *testing.T) {
	c := newCluster(t, defaults())
	v1 := randomBytes(5 * 64 << 10)
	v2 := randomBytes(3*64<<10 + 7)
	c.put(t, "f", v1, false)

	err := c.client.Put(context.Background(), "f", bytesAt(v2), int64(len(v2)), false)
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("overwrite without flag: err = %v", err)
	}
	c.put(t, "f", v2, true)
	if got := c.get(t, "f"); !bytes.Equal(got, v2) {
		t.Fatal("did not read the new version")
	}
	// v1's chunks are garbage collected; only v2's 4 chunks x 3 copies remain.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		copies := c.storedCopies()
		total := 0
		for _, n := range copies {
			total += n
		}
		if len(copies) == 4 && total == 12 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("old chunks not collected: %v", c.storedCopies())
}

func TestDeleteRemovesDataFromEveryNode(t *testing.T) {
	c := newCluster(t, defaults())
	c.put(t, "f", randomBytes(4*64<<10), false)
	if err := c.client.Delete(context.Background(), "f"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.client.Stat(context.Background(), "f"); !isNotFound(err) {
		t.Fatalf("stat after delete: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(c.storedCopies()) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("chunks left on disk: %v", c.storedCopies())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDeadNodeIsDetectedAndChunksReReplicated(t *testing.T) {
	c := newCluster(t, defaults())
	data := randomBytes(12 * 64 << 10)
	c.put(t, "f", data, false)

	c.kill("dn1")
	c.waitFor(t, "dn1 declared dead", func(st proto.ClusterStatus) bool { return isDead(st, "dn1") })
	c.waitFor(t, "re-replication to finish", healthy)

	c.assertReplicas(t, "f", 3, "dn1")
	for id, n := range c.storedCopies("dn1") {
		if n != 3 {
			t.Errorf("chunk %s has %d copies on live nodes, want 3", id, n)
		}
	}
	if got := c.get(t, "f"); !bytes.Equal(got, data) {
		t.Fatal("data differs after re-replication")
	}
}

func TestReadsFailOverBeforeMasterNoticesCrash(t *testing.T) {
	// Kill two of four nodes and read immediately: the master still lists
	// them as live, so the client must fail over replica by replica.
	opts := defaults()
	opts.heartbeatTimeout = time.Hour
	c := newCluster(t, opts)
	data := randomBytes(16 * 64 << 10)
	c.put(t, "f", data, false)

	c.kill("dn1")
	c.kill("dn2")
	if got := c.get(t, "f"); !bytes.Equal(got, data) {
		t.Fatal("data differs")
	}
}

func TestTwoFailuresRepairToRemainingNodes(t *testing.T) {
	c := newCluster(t, defaults())
	data := randomBytes(8 * 64 << 10)
	c.put(t, "f", data, false)

	c.kill("dn1")
	c.kill("dn2")
	c.waitFor(t, "both declared dead", func(st proto.ClusterStatus) bool {
		return isDead(st, "dn1") && isDead(st, "dn2")
	})
	// Only two nodes are left, so two copies is the best possible.
	c.waitFor(t, "repair to 2 copies", func(st proto.ClusterStatus) bool {
		return st.Missing == 0 && st.PendingReplications == 0 && func() bool {
			for _, n := range c.storedCopies("dn1", "dn2") {
				if n != 2 {
					return false
				}
			}
			return true
		}()
	})
	c.assertReplicas(t, "f", 2)
	if got := c.get(t, "f"); !bytes.Equal(got, data) {
		t.Fatal("data differs")
	}
}

func TestRejoinedNodeSurplusReplicasAreTrimmed(t *testing.T) {
	c := newCluster(t, defaults())
	c.put(t, "f", randomBytes(6*64<<10), false)

	c.kill("dn1")
	c.waitFor(t, "dn1 dead", func(st proto.ClusterStatus) bool { return isDead(st, "dn1") })
	c.waitFor(t, "repaired", healthy)

	// dn1 comes back with its old copies: now some chunks have 4.
	c.restart(t, "dn1")
	c.waitFor(t, "dn1 alive", func(st proto.ClusterStatus) bool { return aliveCount(st) == 4 })
	c.waitFor(t, "surplus trimmed", func(st proto.ClusterStatus) bool {
		if !healthy(st) {
			return false
		}
		for _, n := range c.storedCopies() {
			if n != 3 {
				return false
			}
		}
		return true
	})
	c.assertReplicas(t, "f", 3)
}

// corrupt flips one payload byte of a chunk file on disk, the way a failing
// disk or a bad cable would, without the store noticing.
func corrupt(t *testing.T, n *node, id proto.ChunkID) {
	t.Helper()
	h := id.String()
	path := filepath.Join(n.dir, "chunks", h[:2], h+".chunk")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[16+len(b[16:])/2] ^= 0xff
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCorruptReplicasAreSkippedOnRead(t *testing.T) {
	c := newCluster(t, defaults())
	data := randomBytes(4 * 64 << 10)
	c.put(t, "f", data, false)
	fi, _ := c.client.Stat(context.Background(), "f")

	// Corrupt two of the three copies of every chunk.
	for _, ch := range fi.Chunks {
		for _, r := range ch.Replicas[:2] {
			corrupt(t, c.nodes[r.ID], ch.ID)
		}
	}
	if got := c.get(t, "f"); !bytes.Equal(got, data) {
		t.Fatal("client returned corrupt data")
	}
}

func TestScrubberFindsCorruptionAndClusterHeals(t *testing.T) {
	opts := defaults()
	opts.scrub = 100 * time.Millisecond
	c := newCluster(t, opts)
	data := randomBytes(3 * 64 << 10)
	c.put(t, "f", data, false)
	fi, _ := c.client.Stat(context.Background(), "f")

	victim := c.nodes[fi.Chunks[0].Replicas[0].ID]
	corrupt(t, victim, fi.Chunks[0].ID)

	// The scrubber quarantines the bad copy, it drops out of the block
	// report, and the master re-replicates from a healthy one.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ents, _ := os.ReadDir(filepath.Join(victim.dir, "corrupt"))
		if len(ents) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scrubber did not quarantine the corrupt chunk")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.waitFor(t, "healed", func(st proto.ClusterStatus) bool {
		return healthy(st) && c.storedCopies()[fi.Chunks[0].ID] == 3
	})
	for _, n := range c.nodes {
		for _, id := range n.dn.Store().List() {
			if ok, err := n.dn.Store().Verify(id); !ok || err != nil {
				t.Fatalf("%s holds bad chunk %s after healing", n.id, id)
			}
		}
	}
}

func TestMasterRestartRecoversNamespaceAndLocations(t *testing.T) {
	opts := defaults()
	opts.safeMode = 300 * time.Millisecond
	c := newCluster(t, opts)
	want := map[string][]byte{}
	for i := 0; i < 12; i++ { // > CheckpointEvery, so snapshot + WAL are both used
		name := fmt.Sprintf("file-%02d", i)
		want[name] = randomBytes(64<<10 + i*1000)
		c.put(t, name, want[name], false)
	}
	for _, name := range []string{"file-03", "file-07"} {
		if err := c.client.Delete(context.Background(), name); err != nil {
			t.Fatal(err)
		}
		delete(want, name)
	}

	c.restartMaster(t)
	c.waitFor(t, "out of safe mode and healthy", func(st proto.ClusterStatus) bool {
		return healthy(st) && aliveCount(st) == 4
	})

	files, err := c.client.List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(want) {
		t.Fatalf("after restart: %d files, want %d", len(files), len(want))
	}
	for name, data := range want {
		if got := c.get(t, name); !bytes.Equal(got, data) {
			t.Fatalf("%s differs after master restart", name)
		}
		c.assertReplicas(t, name, 3)
	}
}

func TestWriteSurvivesUndetectedDeadNode(t *testing.T) {
	// The master still believes dn1 is alive and will place chunks on it.
	// Writes must succeed anyway: a dead pipeline head makes the client
	// retry elsewhere; a dead node mid-pipeline just shortens the chain.
	opts := defaults()
	opts.heartbeatTimeout = time.Hour
	c := newCluster(t, opts)
	c.kill("dn1")

	data := randomBytes(20 * 64 << 10)
	c.put(t, "f", data, false)
	if got := c.get(t, "f"); !bytes.Equal(got, data) {
		t.Fatal("data differs")
	}
	fi, _ := c.client.Stat(context.Background(), "f")
	for i, ch := range fi.Chunks {
		live := 0
		for _, r := range ch.Replicas {
			if r.ID != "dn1" {
				live++
			}
		}
		if live < opts.minReplicas {
			t.Errorf("chunk %d on %d live nodes, below the write quorum", i, live)
		}
	}
}

func TestWriteRefusedWithoutQuorum(t *testing.T) {
	c := newCluster(t, defaults())
	c.kill("dn1")
	c.kill("dn2")
	c.kill("dn3")
	c.waitFor(t, "one node left", func(st proto.ClusterStatus) bool { return aliveCount(st) == 1 })
	c.client.Attempts = 1
	err := c.client.Put(context.Background(), "f", bytesAt("x"), 1, false)
	if err == nil || !strings.Contains(err.Error(), "not enough live datanodes") {
		t.Fatalf("err = %v", err)
	}
}

func TestConcurrentClients(t *testing.T) {
	c := newCluster(t, defaults())
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprintf("c%d", i)
			data := randomBytes(3*64<<10 + i)
			if err := c.client.Put(context.Background(), name, bytesAt(data), int64(len(data)), false); err != nil {
				errs <- err
				return
			}
			var m memFile
			if _, err := c.client.Get(context.Background(), name, &m); err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(m.buf, data) {
				errs <- fmt.Errorf("%s differs", name)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
