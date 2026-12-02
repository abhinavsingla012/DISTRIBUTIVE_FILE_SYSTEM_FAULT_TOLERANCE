// Package cluster holds end-to-end tests: a real master and real datanodes
// talking HTTP over loopback, with crashes, disk corruption and restarts
// injected while they run.
package cluster

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/client"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/datanode"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/master"
	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

type options struct {
	nodes            int
	replication      int
	minReplicas      int
	heartbeatTimeout time.Duration
	safeMode         time.Duration
	scrub            time.Duration
	chunkSize        int64
}

func defaults() options {
	return options{
		nodes:            4,
		replication:      3,
		minReplicas:      2,
		heartbeatTimeout: 400 * time.Millisecond,
		safeMode:         -1, // none
		chunkSize:        64 << 10,
	}
}

type server struct {
	addr   string
	srv    *http.Server
	cancel context.CancelFunc
	done   chan struct{}
}

// stop simulates a crash: the listener and every open connection are closed
// at once and background loops stop.
func (s *server) stop() {
	s.cancel()
	s.srv.Close()
	<-s.done
}

type node struct {
	id  string
	dir string
	dn  *datanode.DataNode
	*server
}

type testCluster struct {
	opts   options
	dir    string
	log    *slog.Logger
	master *master.Master
	ms     *server
	mu     sync.Mutex
	nodes  map[string]*node
	client *client.Client
}

func newCluster(t testing.TB, opts options) *testCluster {
	c := &testCluster{
		opts:  opts,
		dir:   t.TempDir(),
		nodes: map[string]*node{},
		log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if os.Getenv("DFS_TEST_LOG") != "" {
		c.log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	c.startMaster(t, "127.0.0.1:0")
	for i := 1; i <= opts.nodes; i++ {
		c.startNode(t, fmt.Sprintf("dn%d", i), "127.0.0.1:0")
	}
	c.client = client.New("http://" + c.ms.addr)
	c.client.ChunkSize = opts.chunkSize
	c.client.Logger = c.log
	t.Cleanup(c.shutdown)
	c.waitFor(t, "all datanodes registered", func(st proto.ClusterStatus) bool {
		return aliveCount(st) == opts.nodes
	})
	return c
}

func listen(t testing.TB, addr string) net.Listener {
	var ln net.Listener
	var err error
	// A restarted server rebinds its old port; give the OS a moment.
	for i := 0; i < 50; i++ {
		if ln, err = net.Listen("tcp", addr); err == nil {
			return ln
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("listen %s: %v", addr, err)
	return nil
}

func run(ln net.Listener, h http.Handler, loop func(context.Context)) *server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &server{addr: ln.Addr().String(), srv: &http.Server{Handler: h}, cancel: cancel, done: make(chan struct{})}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); s.srv.Serve(ln) }()
	go func() { defer wg.Done(); loop(ctx) }()
	go func() { wg.Wait(); close(s.done) }()
	return s
}

func (c *testCluster) startMaster(t testing.TB, addr string) {
	m, err := master.New(master.Config{
		DataDir:            filepath.Join(c.dir, "master"),
		Replication:        c.opts.replication,
		MinReplicas:        c.opts.minReplicas,
		HeartbeatTimeout:   c.opts.heartbeatTimeout,
		SafeMode:           c.opts.safeMode,
		ReplicationTimeout: 5 * time.Second,
		ReconcileInterval:  25 * time.Millisecond,
		CheckpointEvery:    5, // exercise checkpointing in every test
		Logger:             c.log.With("role", "master"),
	})
	if err != nil {
		t.Fatal(err)
	}
	c.master = m
	c.ms = run(listen(t, addr), m.Handler(), m.Run)
}

func (c *testCluster) stopMaster() {
	c.ms.stop()
	c.master.Close()
}

func (c *testCluster) restartMaster(t testing.TB) {
	c.stopMaster()
	c.startMaster(t, c.ms.addr)
}

func (c *testCluster) startNode(t testing.TB, id, addr string) *node {
	ln := listen(t, addr)
	dir := filepath.Join(c.dir, id)
	dn, err := datanode.New(datanode.Config{
		ID:                id,
		Addr:              "http://" + ln.Addr().String(),
		DataDir:           dir,
		MasterURL:         "http://" + c.masterAddr(),
		HeartbeatInterval: 50 * time.Millisecond,
		ScrubInterval:     c.opts.scrub,
		Logger:            c.log,
	})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{id: id, dir: dir, dn: dn, server: run(ln, dn.Handler(), dn.Run)}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	return n
}

func (c *testCluster) masterAddr() string { return c.ms.addr }

func (c *testCluster) kill(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	n.stop()
}

// restart brings a killed node back with the data it had on disk.
func (c *testCluster) restart(t testing.TB, id string) {
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	c.startNode(t, id, n.addr)
}

func (c *testCluster) shutdown() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.nodes {
		select {
		case <-n.done:
		default:
			n.stop()
		}
	}
	select {
	case <-c.ms.done:
	default:
		c.stopMaster()
	}
}

func (c *testCluster) status(t testing.TB) proto.ClusterStatus {
	st, err := c.client.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func (c *testCluster) waitFor(t testing.TB, what string, cond func(proto.ClusterStatus) bool) proto.ClusterStatus {
	deadline := time.Now().Add(15 * time.Second)
	var st proto.ClusterStatus
	for time.Now().Before(deadline) {
		var err error
		st, err = c.client.Status(context.Background())
		if err == nil && cond(st) {
			return st
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; last status: %+v", what, st)
	return st
}

// healthy: no repairs pending, every chunk at full replication.
func healthy(st proto.ClusterStatus) bool {
	return !st.SafeMode && st.UnderReplicated == 0 && st.OverReplicated == 0 && st.Missing == 0 && st.PendingReplications == 0
}

func aliveCount(st proto.ClusterStatus) int {
	k := 0
	for _, n := range st.Nodes {
		if n.Alive {
			k++
		}
	}
	return k
}

func isDead(st proto.ClusterStatus, id string) bool {
	for _, n := range st.Nodes {
		if n.ID == id {
			return !n.Alive
		}
	}
	return false
}

// storedCopies counts chunk files across every datanode's disk.
func (c *testCluster) storedCopies(skip ...string) map[proto.ChunkID]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[proto.ChunkID]int{}
outer:
	for id, n := range c.nodes {
		for _, s := range skip {
			if s == id {
				continue outer
			}
		}
		for _, ch := range n.dn.Store().List() {
			out[ch]++
		}
	}
	return out
}

// memFile is an in-memory io.WriterAt for downloads.
type memFile struct {
	mu  sync.Mutex
	buf []byte
}

func (m *memFile) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if end := int(off) + len(p); end > len(m.buf) {
		m.buf = append(m.buf, make([]byte, end-len(m.buf))...)
	}
	copy(m.buf[off:], p)
	return len(p), nil
}

type bytesAt []byte

func (b bytesAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(b)) {
		return 0, io.EOF
	}
	n := copy(p, b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (c *testCluster) put(t testing.TB, name string, data []byte, overwrite bool) {
	t.Helper()
	if err := c.client.Put(context.Background(), name, bytesAt(data), int64(len(data)), overwrite); err != nil {
		t.Fatalf("put %s: %v", name, err)
	}
}

func (c *testCluster) get(t testing.TB, name string) []byte {
	t.Helper()
	var m memFile
	n, err := c.client.Get(context.Background(), name, &m)
	if err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	return m.buf[:n]
}

func isNotFound(err error) bool { return client.IsNotFound(err) }
