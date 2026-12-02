// Package proto defines the wire types shared by the master, the datanodes
// and the client. Everything travels as JSON over HTTP, except chunk payloads,
// which travel as raw bytes.
package proto

import (
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// HeaderChecksum carries the CRC-32C of a chunk payload as 8 hex digits.
	HeaderChecksum = "X-Dfs-Checksum"
	// HeaderPipeline lists the downstream datanode addresses a chunk write must
	// be forwarded to, comma separated, in order.
	HeaderPipeline = "X-Dfs-Pipeline"

	// MaxChunkSize bounds a single chunk. Datanodes refuse anything larger.
	MaxChunkSize = 64 << 20
	// DefaultChunkSize is used by the client when none is given.
	DefaultChunkSize = 4 << 20
	// MaxNameLen bounds file names.
	MaxNameLen = 1024
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the CRC-32C of b. CRC-32C is hardware accelerated on
// amd64 and arm64, so checksumming runs at several GB/s.
func Checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// NewCRC returns a streaming CRC-32C accumulator.
func NewCRC() *CRC { return &CRC{} }

// CRC is an io.Writer that accumulates a CRC-32C.
type CRC struct{ sum uint32 }

func (c *CRC) Write(p []byte) (int, error) {
	c.sum = crc32.Update(c.sum, castagnoli, p)
	return len(p), nil
}

// Sum returns the checksum of everything written so far.
func (c *CRC) Sum() uint32 { return c.sum }

// FormatChecksum renders a checksum for HeaderChecksum.
func FormatChecksum(sum uint32) string { return fmt.Sprintf("%08x", sum) }

// ParseChecksum parses the value of HeaderChecksum.
func ParseChecksum(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("bad checksum %q", s)
	}
	return uint32(v), nil
}

// ChunkID identifies an immutable chunk. It is random, so the master never
// has to persist a counter and two masters (or two lifetimes of one master)
// cannot hand out the same ID in practice.
type ChunkID uint64

func (c ChunkID) String() string { return fmt.Sprintf("%016x", uint64(c)) }

// ParseChunkID parses the 16-hex-digit form produced by String.
func ParseChunkID(s string) (ChunkID, error) {
	if len(s) != 16 {
		return 0, fmt.Errorf("bad chunk id %q", s)
	}
	v, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("bad chunk id %q", s)
	}
	return ChunkID(v), nil
}

func (c ChunkID) MarshalText() ([]byte, error) { return []byte(c.String()), nil }

func (c *ChunkID) UnmarshalText(b []byte) error {
	v, err := ParseChunkID(string(b))
	if err != nil {
		return err
	}
	*c = v
	return nil
}

// ValidateName checks a file name. Names are opaque keys (like S3 object
// keys): they never become paths on any disk, so "../" or "/etc/passwd" are
// harmless strings rather than path traversal.
func ValidateName(name string) error {
	switch {
	case name == "":
		return errors.New("empty file name")
	case len(name) > MaxNameLen:
		return fmt.Errorf("file name longer than %d bytes", MaxNameLen)
	case !utf8.ValidString(name):
		return errors.New("file name is not valid UTF-8")
	case strings.ContainsAny(name, "\x00\n\r"):
		return errors.New("file name contains a control character")
	}
	return nil
}

// Node names a datanode and where to reach it.
type Node struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

// Op is a command the master hands a datanode in a heartbeat response.
type Op string

const (
	// OpReplicate: fetch Chunk from Source and store it locally.
	OpReplicate Op = "replicate"
	// OpDelete: remove Chunk.
	OpDelete Op = "delete"
	// OpVerify: re-read Chunk, and quarantine it if its checksum is wrong.
	OpVerify Op = "verify"
)

type Command struct {
	Op       Op      `json:"op"`
	Chunk    ChunkID `json:"chunk"`
	Source   string  `json:"source,omitempty"`
	Size     int64   `json:"size,omitempty"`
	Checksum uint32  `json:"checksum,omitempty"`
}

// HeartbeatRequest is sent by every datanode every heartbeat interval. It
// doubles as a full block report: the master rebuilds chunk locations from
// these and never persists them.
type HeartbeatRequest struct {
	NodeID    string    `json:"node_id"`
	Addr      string    `json:"addr"`
	UsedBytes int64     `json:"used_bytes"`
	Chunks    []ChunkID `json:"chunks"`
}

type HeartbeatResponse struct {
	Commands []Command `json:"commands,omitempty"`
}

type AllocateRequest struct {
	// Exclude lists node IDs the client failed to write to.
	Exclude []string `json:"exclude,omitempty"`
	// Size is the chunk's size, used to balance placement.
	Size int64 `json:"size"`
}

type AllocateResponse struct {
	Chunk ChunkID `json:"chunk"`
	// Replicas is the write pipeline, in order.
	Replicas []Node `json:"replicas"`
	// MinReplicas is how many of them must store the chunk for the master
	// to accept the commit.
	MinReplicas int `json:"min_replicas"`
}

// StoreResponse is a datanode's answer to a chunk write: the IDs of every
// node in the pipeline (itself and downstream) that durably stored it.
type StoreResponse struct {
	Stored []string `json:"stored"`
	Errors []string `json:"errors,omitempty"`
}

type ChunkInfo struct {
	ID       ChunkID `json:"id"`
	Size     int64   `json:"size"`
	Checksum uint32  `json:"checksum"`
	// Replicas: in a commit, the node IDs that stored the chunk (Addr may be
	// empty); in a file lookup, the live nodes that hold it.
	Replicas []Node `json:"replicas,omitempty"`
}

type CommitRequest struct {
	Name      string      `json:"name"`
	Size      int64       `json:"size"`
	ChunkSize int64       `json:"chunk_size"`
	Chunks    []ChunkInfo `json:"chunks"`
	Overwrite bool        `json:"overwrite"`
}

type FileInfo struct {
	Name      string      `json:"name"`
	Size      int64       `json:"size"`
	ChunkSize int64       `json:"chunk_size"`
	Created   time.Time   `json:"created"`
	Chunks    []ChunkInfo `json:"chunks,omitempty"`
}

type ListResponse struct {
	Files []FileInfo `json:"files"`
}

type BadReplicaRequest struct {
	Chunk  ChunkID `json:"chunk"`
	NodeID string  `json:"node_id"`
}

type NodeStatus struct {
	ID        string    `json:"id"`
	Addr      string    `json:"addr"`
	Alive     bool      `json:"alive"`
	LastSeen  time.Time `json:"last_seen"`
	Chunks    int       `json:"chunks"`
	UsedBytes int64     `json:"used_bytes"`
}

type ClusterStatus struct {
	SafeMode            bool         `json:"safe_mode"`
	Replication         int          `json:"replication"`
	MinReplicas         int          `json:"min_replicas"`
	Files               int          `json:"files"`
	Chunks              int          `json:"chunks"`
	UnderReplicated     int          `json:"under_replicated"`
	OverReplicated      int          `json:"over_replicated"`
	Missing             int          `json:"missing"`
	PendingReplications int          `json:"pending_replications"`
	Nodes               []NodeStatus `json:"nodes"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}
