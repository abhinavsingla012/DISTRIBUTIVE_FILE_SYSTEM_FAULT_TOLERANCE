// Package master implements the metadata server. It owns the namespace
// (file -> chunks), learns where chunks live from datanode heartbeats,
// detects dead datanodes and drives repair. It never touches file data.
package master

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

type Config struct {
	DataDir string
	// Replication is the target number of copies of every chunk.
	Replication int
	// MinReplicas is how many copies a write must reach to be accepted.
	MinReplicas int
	// HeartbeatTimeout: a datanode silent this long is declared dead.
	HeartbeatTimeout time.Duration
	// SafeMode: after startup, wait this long for block reports before
	// repairing or garbage collecting. Without it a restarted master would
	// think every chunk is missing and start a replication storm.
	SafeMode time.Duration
	// ReplicationTimeout: a scheduled copy that has not shown up in the
	// target's block report by then is rescheduled.
	ReplicationTimeout time.Duration
	// MaxReplicationsPerNode caps concurrent repairs landing on one node.
	MaxReplicationsPerNode int
	// PendingTTL: allocated but never committed chunks become garbage after this.
	PendingTTL time.Duration
	// CheckpointEvery: snapshot the namespace after this many WAL records.
	CheckpointEvery int
	// ReconcileInterval: how often failure detection and repair run.
	ReconcileInterval time.Duration
	Logger            *slog.Logger
}

func (c *Config) setDefaults() {
	if c.Replication <= 0 {
		c.Replication = 3
	}
	if c.MinReplicas <= 0 {
		c.MinReplicas = min(2, c.Replication)
	}
	if c.HeartbeatTimeout <= 0 {
		c.HeartbeatTimeout = 10 * time.Second
	}
	if c.SafeMode < 0 {
		c.SafeMode = 0
	} else if c.SafeMode == 0 {
		c.SafeMode = c.HeartbeatTimeout
	}
	if c.ReplicationTimeout <= 0 {
		c.ReplicationTimeout = time.Minute
	}
	if c.MaxReplicationsPerNode <= 0 {
		c.MaxReplicationsPerNode = 4
	}
	if c.PendingTTL <= 0 {
		c.PendingTTL = time.Hour
	}
	if c.CheckpointEvery <= 0 {
		c.CheckpointEvery = 1000
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

type nodeState struct {
	id       string
	addr     string
	alive    bool
	lastSeen time.Time
	used     int64
	// reserved estimates bytes placed on the node since its last heartbeat,
	// so a burst of allocations spreads out instead of piling on one node.
	reserved int64
	chunks   map[proto.ChunkID]struct{}
	// deleting holds chunks the master told this node to drop; they are not
	// counted as replicas even if a report still lists them.
	deleting map[proto.ChunkID]struct{}
	commands []proto.Command
	inflight int
}

type chunkState struct {
	meta      chunkMeta
	locations map[string]struct{} // node IDs, dead ones included
}

type replTask struct {
	target   string
	deadline time.Time
}

type Master struct {
	cfg Config
	log *slog.Logger

	mu        sync.Mutex
	journal   *journal
	files     map[string]*fileMeta
	chunks    map[proto.ChunkID]*chunkState
	pending   map[proto.ChunkID]time.Time
	nodes     map[string]*nodeState
	repl      map[proto.ChunkID]replTask
	safeUntil time.Time
	wasSafe   bool
}

// New recovers the namespace from disk and returns a master in safe mode.
func New(cfg Config) (*Master, error) {
	cfg.setDefaults()
	if cfg.MinReplicas > cfg.Replication {
		return nil, fmt.Errorf("min replicas (%d) > replication (%d)", cfg.MinReplicas, cfg.Replication)
	}
	j, files, err := openJournal(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("open journal: %w", err)
	}
	m := &Master{
		cfg:       cfg,
		log:       cfg.Logger,
		journal:   j,
		files:     files,
		chunks:    make(map[proto.ChunkID]*chunkState),
		pending:   make(map[proto.ChunkID]time.Time),
		nodes:     make(map[string]*nodeState),
		repl:      make(map[proto.ChunkID]replTask),
		safeUntil: time.Now().Add(cfg.SafeMode),
		wasSafe:   cfg.SafeMode > 0,
	}
	for _, f := range files {
		for _, c := range f.Chunks {
			m.chunks[c.ID] = &chunkState{meta: c, locations: make(map[string]struct{})}
		}
	}
	m.log.Info("master started", "files", len(files), "chunks", len(m.chunks),
		"replication", cfg.Replication, "min_replicas", cfg.MinReplicas, "safe_mode", cfg.SafeMode)
	return m, nil
}

// Run performs failure detection and repair until ctx is cancelled.
func (m *Master) Run(ctx context.Context) {
	t := time.NewTicker(m.cfg.ReconcileInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.reconcile(time.Now())
		}
	}
}

func (m *Master) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.journal.close()
}

// apiError carries an HTTP status to the handler layer.
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func errf(status int, format string, args ...any) error {
	return &apiError{status: status, msg: fmt.Sprintf(format, args...)}
}

// ---------------------------------------------------------------------------
// Heartbeats

func (m *Master) heartbeat(req proto.HeartbeatRequest) ([]proto.Command, error) {
	if req.NodeID == "" || req.Addr == "" {
		return nil, errf(http.StatusBadRequest, "node_id and addr are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()

	n := m.nodes[req.NodeID]
	switch {
	case n == nil:
		n = &nodeState{id: req.NodeID, chunks: map[proto.ChunkID]struct{}{}, deleting: map[proto.ChunkID]struct{}{}}
		m.nodes[req.NodeID] = n
		m.log.Info("datanode registered", "node", req.NodeID, "addr", req.Addr, "chunks", len(req.Chunks))
	case !n.alive:
		m.log.Info("datanode rejoined", "node", req.NodeID, "addr", req.Addr, "chunks", len(req.Chunks))
	}
	n.addr = req.Addr
	n.alive = true
	n.lastSeen = now
	n.used = req.UsedBytes
	n.reserved = 0

	// The report is the full truth about this node: forget what it held
	// before and rebuild from the list.
	for c := range n.chunks {
		if cs := m.chunks[c]; cs != nil {
			delete(cs.locations, n.id)
		}
	}
	reported := make(map[proto.ChunkID]struct{}, len(req.Chunks))
	n.chunks = make(map[proto.ChunkID]struct{}, len(req.Chunks))
	safe := now.Before(m.safeUntil)
	for _, c := range req.Chunks {
		reported[c] = struct{}{}
		if _, gone := n.deleting[c]; gone {
			continue
		}
		if cs := m.chunks[c]; cs != nil {
			cs.locations[n.id] = struct{}{}
			n.chunks[c] = struct{}{}
			if t, ok := m.repl[c]; ok && t.target == n.id {
				m.finishRepl(c)
				m.log.Info("re-replication complete", "chunk", c, "node", n.id, "replicas", m.liveCount(cs))
			}
			continue
		}
		if _, ok := m.pending[c]; ok {
			n.chunks[c] = struct{}{} // write in progress, not committed yet
			continue
		}
		// Not part of any file: an orphan from a deleted/overwritten file,
		// an abandoned upload or a trimmed extra replica.
		if !safe {
			m.queueDelete(n, c, "orphan chunk")
		}
	}
	for c := range n.deleting {
		if _, still := reported[c]; !still {
			delete(n.deleting, c)
		}
	}
	cmds := n.commands
	n.commands = nil
	return cmds, nil
}

func (m *Master) queueDelete(n *nodeState, c proto.ChunkID, why string) {
	if _, already := n.deleting[c]; already {
		return
	}
	n.deleting[c] = struct{}{}
	delete(n.chunks, c)
	if cs := m.chunks[c]; cs != nil {
		delete(cs.locations, n.id)
	}
	n.commands = append(n.commands, proto.Command{Op: proto.OpDelete, Chunk: c})
	m.log.Debug("delete queued", "node", n.id, "chunk", c, "reason", why)
}

// ---------------------------------------------------------------------------
// Writes

func (m *Master) allocate(req proto.AllocateRequest) (proto.AllocateResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var cands []*nodeState
	for _, n := range m.nodes {
		if n.alive && !slices.Contains(req.Exclude, n.id) {
			cands = append(cands, n)
		}
	}
	if len(cands) < m.cfg.MinReplicas {
		return proto.AllocateResponse{}, errf(http.StatusServiceUnavailable,
			"not enough live datanodes: %d available, %d required", len(cands), m.cfg.MinReplicas)
	}
	// Least loaded first; shuffle first so ties are broken randomly.
	rand.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	sort.SliceStable(cands, func(i, j int) bool {
		return cands[i].used+cands[i].reserved < cands[j].used+cands[j].reserved
	})
	cands = cands[:min(m.cfg.Replication, len(cands))]

	id := m.newChunkID()
	m.pending[id] = time.Now()
	resp := proto.AllocateResponse{Chunk: id, MinReplicas: m.cfg.MinReplicas}
	for _, n := range cands {
		n.reserved += req.Size
		resp.Replicas = append(resp.Replicas, proto.Node{ID: n.id, Addr: n.addr})
	}
	return resp, nil
}

func (m *Master) newChunkID() proto.ChunkID {
	for {
		id := proto.ChunkID(rand.Uint64())
		if _, used := m.chunks[id]; used {
			continue
		}
		if _, used := m.pending[id]; used {
			continue
		}
		return id
	}
}

func (m *Master) commit(req proto.CommitRequest) error {
	err := m.doCommit(req)
	if err != nil {
		// A failed commit is final for these chunks (the client starts over
		// with new ones). Releasing them lets the next block reports garbage
		// collect the copies now instead of after PendingTTL.
		m.mu.Lock()
		for _, c := range req.Chunks {
			delete(m.pending, c.ID)
		}
		m.mu.Unlock()
	}
	return err
}

func (m *Master) doCommit(req proto.CommitRequest) error {
	if err := proto.ValidateName(req.Name); err != nil {
		return errf(http.StatusBadRequest, "%v", err)
	}
	if req.ChunkSize <= 0 || req.ChunkSize > proto.MaxChunkSize {
		return errf(http.StatusBadRequest, "chunk size must be in (0, %d]", proto.MaxChunkSize)
	}
	var total int64
	for _, c := range req.Chunks {
		if c.Size <= 0 || c.Size > req.ChunkSize {
			return errf(http.StatusBadRequest, "chunk %s has invalid size %d", c.ID, c.Size)
		}
		total += c.Size
	}
	if total != req.Size {
		return errf(http.StatusBadRequest, "chunk sizes add up to %d, file size is %d", total, req.Size)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for _, c := range req.Chunks {
		if _, ok := m.pending[c.ID]; !ok {
			return errf(http.StatusBadRequest, "chunk %s was not allocated or has expired", c.ID)
		}
		if n := m.knownNodes(c.Replicas); n < m.cfg.MinReplicas {
			return errf(http.StatusBadRequest, "chunk %s stored on %d nodes, need %d", c.ID, n, m.cfg.MinReplicas)
		}
	}
	old, exists := m.files[req.Name]
	if exists && !req.Overwrite {
		return errf(http.StatusConflict, "file %q already exists", req.Name)
	}

	fm := &fileMeta{Name: req.Name, Size: req.Size, ChunkSize: req.ChunkSize, Created: time.Now().UTC()}
	for _, c := range req.Chunks {
		fm.Chunks = append(fm.Chunks, chunkMeta{ID: c.ID, Size: c.Size, Checksum: c.Checksum})
	}
	// Durable first, then visible.
	if err := m.journal.append(walRecord{Op: recPut, File: fm}); err != nil {
		return errf(http.StatusInternalServerError, "journal: %v", err)
	}
	if exists {
		m.dropChunks(old)
	}
	m.files[req.Name] = fm
	for _, c := range req.Chunks {
		cs := &chunkState{meta: chunkMeta{ID: c.ID, Size: c.Size, Checksum: c.Checksum}, locations: map[string]struct{}{}}
		for _, r := range c.Replicas {
			if n := m.nodes[r.ID]; n != nil {
				cs.locations[r.ID] = struct{}{}
				n.chunks[c.ID] = struct{}{}
			}
		}
		m.chunks[c.ID] = cs
		delete(m.pending, c.ID)
	}
	m.log.Info("file committed", "name", req.Name, "size", req.Size, "chunks", len(req.Chunks), "overwrite", exists)
	m.maybeCheckpoint()
	return nil
}

func (m *Master) knownNodes(rs []proto.Node) int {
	seen := map[string]bool{}
	for _, r := range rs {
		if m.nodes[r.ID] != nil {
			seen[r.ID] = true
		}
	}
	return len(seen)
}

func (m *Master) remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	fm, ok := m.files[name]
	if !ok {
		return errf(http.StatusNotFound, "file %q not found", name)
	}
	if err := m.journal.append(walRecord{Op: recDelete, Name: name}); err != nil {
		return errf(http.StatusInternalServerError, "journal: %v", err)
	}
	delete(m.files, name)
	m.dropChunks(fm)
	m.log.Info("file deleted", "name", name, "chunks", len(fm.Chunks))
	m.maybeCheckpoint()
	return nil
}

// dropChunks forgets a file's chunks and tells live holders to delete them.
// Dead holders are cleaned up when they come back: their report will list
// chunks the master no longer knows.
func (m *Master) dropChunks(fm *fileMeta) {
	for _, c := range fm.Chunks {
		cs := m.chunks[c.ID]
		if cs == nil {
			continue
		}
		for id := range cs.locations {
			if n := m.nodes[id]; n != nil && n.alive {
				m.queueDelete(n, c.ID, "file removed")
			}
		}
		m.finishRepl(c.ID)
		delete(m.chunks, c.ID)
	}
}

func (m *Master) maybeCheckpoint() {
	if m.journal.records < m.cfg.CheckpointEvery {
		return
	}
	if err := m.journal.checkpoint(m.files); err != nil {
		// The WAL still has everything; checkpointing is an optimisation.
		m.log.Error("checkpoint failed", "err", err)
		return
	}
	m.log.Info("checkpoint written", "files", len(m.files))
}

// ---------------------------------------------------------------------------
// Reads

func (m *Master) lookup(name string) (proto.FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fm, ok := m.files[name]
	if !ok {
		return proto.FileInfo{}, errf(http.StatusNotFound, "file %q not found", name)
	}
	fi := fileInfo(fm)
	for _, c := range fm.Chunks {
		var reps []proto.Node
		if cs := m.chunks[c.ID]; cs != nil {
			for id := range cs.locations {
				if n := m.nodes[id]; n != nil && n.alive {
					reps = append(reps, proto.Node{ID: n.id, Addr: n.addr})
				}
			}
		}
		// Spread reads across replicas.
		rand.Shuffle(len(reps), func(a, b int) { reps[a], reps[b] = reps[b], reps[a] })
		fi.Chunks = append(fi.Chunks, proto.ChunkInfo{ID: c.ID, Size: c.Size, Checksum: c.Checksum, Replicas: reps})
	}
	return fi, nil
}

func fileInfo(fm *fileMeta) proto.FileInfo {
	return proto.FileInfo{Name: fm.Name, Size: fm.Size, ChunkSize: fm.ChunkSize, Created: fm.Created}
}

func (m *Master) list(prefix string) proto.ListResponse {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := proto.ListResponse{Files: []proto.FileInfo{}}
	for name, fm := range m.files {
		if strings.HasPrefix(name, prefix) {
			out.Files = append(out.Files, fileInfo(fm))
		}
	}
	sort.Slice(out.Files, func(i, j int) bool { return out.Files[i].Name < out.Files[j].Name })
	return out
}

// reportBad handles a client that read a replica whose checksum did not
// match. The master does not trust the client blindly (its own network or
// memory may be at fault); it asks the datanode to re-verify. If the replica
// really is corrupt the datanode quarantines it, it disappears from the next
// block report and normal re-replication repairs the chunk.
func (m *Master) reportBad(req proto.BadReplicaRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.nodes[req.NodeID]
	if n == nil {
		return errf(http.StatusNotFound, "unknown node %q", req.NodeID)
	}
	if m.chunks[req.Chunk] == nil {
		return errf(http.StatusNotFound, "unknown chunk %s", req.Chunk)
	}
	if n.alive {
		n.commands = append(n.commands, proto.Command{Op: proto.OpVerify, Chunk: req.Chunk})
	}
	m.log.Warn("client reported bad replica", "chunk", req.Chunk, "node", req.NodeID)
	return nil
}

func (m *Master) status() proto.ClusterStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := proto.ClusterStatus{
		SafeMode:            time.Now().Before(m.safeUntil),
		Replication:         m.cfg.Replication,
		MinReplicas:         m.cfg.MinReplicas,
		Files:               len(m.files),
		Chunks:              len(m.chunks),
		PendingReplications: len(m.repl),
		Nodes:               []proto.NodeStatus{},
	}
	for _, cs := range m.chunks {
		switch live := m.liveCount(cs); {
		case live == 0:
			st.Missing++
		case live < m.cfg.Replication:
			st.UnderReplicated++
		case live > m.cfg.Replication:
			st.OverReplicated++
		}
	}
	for _, n := range m.nodes {
		st.Nodes = append(st.Nodes, proto.NodeStatus{
			ID: n.id, Addr: n.addr, Alive: n.alive, LastSeen: n.lastSeen, Chunks: len(n.chunks), UsedBytes: n.used,
		})
	}
	sort.Slice(st.Nodes, func(i, j int) bool { return st.Nodes[i].ID < st.Nodes[j].ID })
	return st
}

func (m *Master) liveCount(cs *chunkState) int {
	k := 0
	for id := range cs.locations {
		if n := m.nodes[id]; n != nil && n.alive {
			k++
		}
	}
	return k
}
