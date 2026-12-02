package master

import (
	"math/rand/v2"
	"sort"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

// reconcile compares the desired state (every chunk has Replication live
// copies) with the observed state (heartbeats) and issues commands to close
// the gap. It is level-triggered: it does not react to individual events
// such as "node X died", it looks at the whole picture every tick. That makes
// it robust to lost commands, crashed datanodes and master restarts: whatever
// was missed is simply noticed again on the next tick.
func (m *Master) reconcile(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.detectFailures(now)

	if now.Before(m.safeUntil) {
		return
	}
	if m.wasSafe {
		m.wasSafe = false
		m.log.Info("leaving safe mode", "nodes", len(m.nodes), "chunks", len(m.chunks))
	}

	for id, t := range m.repl {
		if now.After(t.deadline) {
			m.log.Warn("re-replication timed out, will reschedule", "chunk", id, "target", t.target)
			m.finishRepl(id)
		}
	}
	for id, at := range m.pending {
		if now.Sub(at) > m.cfg.PendingTTL {
			delete(m.pending, id)
		}
	}

	liveNodes := 0
	for _, n := range m.nodes {
		if n.alive {
			liveNodes++
		}
	}
	want := min(m.cfg.Replication, liveNodes)

	type work struct {
		id   proto.ChunkID
		cs   *chunkState
		live []*nodeState
	}
	var under []work
	for id, cs := range m.chunks {
		if _, busy := m.repl[id]; busy {
			continue
		}
		live := m.liveHolders(cs)
		switch {
		case len(live) == 0:
			// Every copy is on a dead node. Nothing to copy from; the chunk
			// comes back if one of those nodes does.
		case len(live) < want:
			under = append(under, work{id, cs, live})
		case len(live) > m.cfg.Replication:
			m.trim(id, cs, live)
		}
	}

	// Most endangered chunks first: a chunk with one copy left is one disk
	// failure away from loss, a chunk with two is not.
	sort.Slice(under, func(i, j int) bool { return len(under[i].live) < len(under[j].live) })
	for _, w := range under {
		target := m.pickTarget(w.id, w.cs)
		if target == nil {
			continue // every candidate is busy; try again next tick
		}
		src := w.live[rand.IntN(len(w.live))]
		target.commands = append(target.commands, proto.Command{
			Op: proto.OpReplicate, Chunk: w.id, Source: src.addr, Size: w.cs.meta.Size, Checksum: w.cs.meta.Checksum,
		})
		target.inflight++
		target.reserved += w.cs.meta.Size
		m.repl[w.id] = replTask{target: target.id, deadline: now.Add(m.cfg.ReplicationTimeout)}
		m.log.Info("re-replication scheduled", "chunk", w.id, "from", src.id, "to", target.id,
			"live_replicas", len(w.live), "target_replicas", want)
	}
}

func (m *Master) detectFailures(now time.Time) {
	for _, n := range m.nodes {
		if !n.alive || now.Sub(n.lastSeen) <= m.cfg.HeartbeatTimeout {
			continue
		}
		n.alive = false
		// Undelivered commands are dropped and pending deletes forgotten: if
		// the node comes back, its block report is reconciled from scratch.
		n.commands = nil
		n.deleting = map[proto.ChunkID]struct{}{}
		for id, t := range m.repl {
			if t.target == n.id {
				m.finishRepl(id)
			}
		}
		m.log.Warn("datanode declared dead", "node", n.id, "silent_for", now.Sub(n.lastSeen).Round(time.Millisecond),
			"chunks_affected", len(n.chunks))
	}
}

func (m *Master) liveHolders(cs *chunkState) []*nodeState {
	var out []*nodeState
	for id := range cs.locations {
		if n := m.nodes[id]; n != nil && n.alive {
			out = append(out, n)
		}
	}
	return out
}

// pickTarget chooses the least loaded live node that does not hold the chunk
// and is not already saturated with repair work.
func (m *Master) pickTarget(id proto.ChunkID, cs *chunkState) *nodeState {
	var best *nodeState
	for _, n := range m.nodes {
		if !n.alive || n.inflight >= m.cfg.MaxReplicationsPerNode {
			continue
		}
		if _, has := cs.locations[n.id]; has {
			continue
		}
		if _, has := n.deleting[id]; has {
			continue
		}
		if best == nil || n.used+n.reserved < best.used+best.reserved {
			best = n
		}
	}
	return best
}

// trim removes one surplus replica, typically after a dead node came back
// holding chunks that were already re-replicated elsewhere. One per tick:
// the location is dropped immediately so the next tick sees the new count.
func (m *Master) trim(id proto.ChunkID, cs *chunkState, live []*nodeState) {
	victim := live[0]
	for _, n := range live[1:] {
		if n.used+n.reserved > victim.used+victim.reserved {
			victim = n
		}
	}
	// Account for the freed space now, not at the next heartbeat, so that
	// several trims in one tick spread across nodes instead of all hitting
	// the same "fullest" node.
	victim.reserved -= cs.meta.Size
	m.queueDelete(victim, id, "over-replicated")
	m.log.Info("removing surplus replica", "chunk", id, "node", victim.id, "live_replicas", len(live))
}

func (m *Master) finishRepl(id proto.ChunkID) {
	t, ok := m.repl[id]
	if !ok {
		return
	}
	if n := m.nodes[t.target]; n != nil && n.inflight > 0 {
		n.inflight--
	}
	delete(m.repl, id)
}
