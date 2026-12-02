// Package datanode implements a chunk server: it stores immutable chunks,
// serves them, forwards writes down a replication pipeline, heartbeats to the
// master, executes the master's repair commands and scrubs its disk for
// silent corruption.
package datanode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

type Config struct {
	ID string
	// Addr is the base URL other nodes and clients use to reach this node,
	// e.g. http://10.0.0.5:9101.
	Addr      string
	DataDir   string
	MasterURL string
	// HeartbeatInterval doubles as the block report interval.
	HeartbeatInterval time.Duration
	// ScrubInterval is the pause between full verification passes over the
	// disk. Zero disables scrubbing.
	ScrubInterval time.Duration
	// MaxReplications caps concurrent repair fetches.
	MaxReplications int
	Logger          *slog.Logger
}

type DataNode struct {
	cfg    Config
	log    *slog.Logger
	store  *Store
	client *http.Client
	sem    chan struct{}

	mu        sync.Mutex
	fetching  map[proto.ChunkID]bool
	masterErr bool
}

func New(cfg Config) (*DataNode, error) {
	if cfg.ID == "" || cfg.Addr == "" || cfg.MasterURL == "" {
		return nil, errors.New("datanode: ID, Addr and MasterURL are required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 2 * time.Second
	}
	if cfg.MaxReplications <= 0 {
		cfg.MaxReplications = 4
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Addr = strings.TrimRight(cfg.Addr, "/")
	cfg.MasterURL = strings.TrimRight(cfg.MasterURL, "/")
	st, err := OpenStore(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	d := &DataNode{
		cfg:      cfg,
		log:      cfg.Logger.With("node", cfg.ID),
		store:    st,
		client:   &http.Client{Timeout: 2 * time.Minute},
		sem:      make(chan struct{}, cfg.MaxReplications),
		fetching: make(map[proto.ChunkID]bool),
	}
	d.log.Info("datanode started", "addr", cfg.Addr, "chunks", len(st.List()), "used_bytes", st.Used())
	return d, nil
}

func (d *DataNode) Store() *Store { return d.store }

// Run heartbeats and scrubs until ctx is cancelled.
func (d *DataNode) Run(ctx context.Context) {
	if d.cfg.ScrubInterval > 0 {
		go d.scrubLoop(ctx)
	}
	t := time.NewTicker(d.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		d.heartbeat(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (d *DataNode) heartbeat(ctx context.Context) {
	req := proto.HeartbeatRequest{NodeID: d.cfg.ID, Addr: d.cfg.Addr, UsedBytes: d.store.Used(), Chunks: d.store.List()}
	var resp proto.HeartbeatResponse
	err := postJSON(ctx, d.client, d.cfg.MasterURL+"/v1/heartbeat", req, &resp)
	d.mu.Lock()
	wasErr := d.masterErr
	d.masterErr = err != nil
	d.mu.Unlock()
	if err != nil {
		if !wasErr && ctx.Err() == nil {
			d.log.Warn("master unreachable, will keep retrying", "err", err)
		}
		return
	}
	if wasErr {
		d.log.Info("master reachable again")
	}
	for _, c := range resp.Commands {
		d.execute(ctx, c)
	}
}

func (d *DataNode) execute(ctx context.Context, c proto.Command) {
	switch c.Op {
	case proto.OpDelete:
		if err := d.store.Delete(c.Chunk); err != nil {
			d.log.Error("delete failed", "chunk", c.Chunk, "err", err)
		}
	case proto.OpVerify:
		go func() {
			ok, err := d.store.Verify(c.Chunk)
			switch {
			case err != nil:
				d.log.Warn("verify failed", "chunk", c.Chunk, "err", err)
			case !ok:
				d.log.Warn("chunk corrupt, quarantined", "chunk", c.Chunk)
			default:
				d.log.Info("chunk verified healthy after client report", "chunk", c.Chunk)
			}
		}()
	case proto.OpReplicate:
		d.mu.Lock()
		busy := d.fetching[c.Chunk]
		d.fetching[c.Chunk] = true
		d.mu.Unlock()
		if busy || d.store.Has(c.Chunk) {
			d.doneFetching(c.Chunk)
			return
		}
		go func() {
			defer d.doneFetching(c.Chunk)
			select {
			case d.sem <- struct{}{}:
				defer func() { <-d.sem }()
			case <-ctx.Done():
				return
			}
			if err := d.fetch(ctx, c); err != nil {
				d.log.Warn("re-replication failed", "chunk", c.Chunk, "source", c.Source, "err", err)
				return
			}
			d.log.Info("re-replicated chunk", "chunk", c.Chunk, "source", c.Source, "bytes", c.Size)
		}()
	default:
		d.log.Warn("unknown command", "op", c.Op)
	}
}

func (d *DataNode) doneFetching(id proto.ChunkID) {
	d.mu.Lock()
	delete(d.fetching, id)
	d.mu.Unlock()
}

// fetch pulls a chunk from a peer. The master's checksum is enforced by
// Store.Write, so a corrupt source cannot spread its corruption.
func (d *DataNode) fetch(ctx context.Context, c proto.Command) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Source+"/v1/chunks/"+c.Chunk.String(), nil)
	if err != nil {
		return err
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("source answered %s", resp.Status)
	}
	return d.store.Write(c.Chunk, c.Size, c.Checksum, resp.Body)
}

func (d *DataNode) scrubLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d.cfg.ScrubInterval):
		}
		bad := 0
		ids := d.store.List()
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			ok, err := d.store.Verify(id)
			if err == nil && !ok {
				bad++
				d.log.Warn("scrubber found corrupt chunk, quarantined", "chunk", id)
			}
		}
		d.log.Debug("scrub pass complete", "chunks", len(ids), "corrupt", bad)
	}
}

// ---------------------------------------------------------------------------
// HTTP

func (d *DataNode) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/chunks/{id}", d.handlePut)
	mux.HandleFunc("GET /v1/chunks/{id}", d.handleGet)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	return mux
}

func (d *DataNode) handleGet(w http.ResponseWriter, r *http.Request) {
	id, err := proto.ParseChunkID(r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f, size, crc, err := d.store.Open(id)
	if errors.Is(err, ErrNotFound) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(proto.HeaderChecksum, proto.FormatChecksum(crc))
	// Copying from an *os.File lets the runtime use sendfile(2): bytes go
	// from page cache to socket without passing through user space.
	io.Copy(w, io.LimitReader(f, size))
}

// handlePut stores a chunk and, if a pipeline is given, forwards it to the
// next node while it is still arriving (chain replication, as in HDFS). The
// client therefore uploads each byte once, and every node's uplink is used
// once, instead of the client pushing N copies over its own link.
//
// The response lists every node in the chain that durably stored the chunk.
// A failure further down does not fail this node's write: the client gets a
// shorter list and the master's repair loop tops the chunk up later.
func (d *DataNode) handlePut(w http.ResponseWriter, r *http.Request) {
	id, err := proto.ParseChunkID(r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	size := r.ContentLength
	if size < 0 || size > proto.MaxChunkSize {
		http.Error(w, "Content-Length required and must be <= max chunk size", http.StatusBadRequest)
		return
	}
	crc, err := proto.ParseChecksum(r.Header.Get(proto.HeaderChecksum))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var downstream []string
	if p := strings.TrimSpace(r.Header.Get(proto.HeaderPipeline)); p != "" {
		downstream = strings.Split(p, ",")
	}

	var body io.Reader = r.Body
	var fwd *forwarder
	results := make(chan proto.StoreResponse, 1)
	if len(downstream) > 0 {
		pr, pw := io.Pipe()
		fwd = &forwarder{pw: pw}
		body = io.TeeReader(r.Body, fwd)
		go func() {
			resp := forwardChain(r.Context(), d.client, downstream, id, size, crc, pr)
			pr.CloseWithError(errors.New("downstream finished"))
			results <- resp
		}()
	}

	localErr := d.store.Write(id, size, crc, body)
	if fwd != nil {
		// Even if the local write failed, keep feeding the pipeline so the
		// rest of the chain still gets the chunk.
		io.Copy(io.Discard, io.LimitReader(body, size))
		fwd.pw.Close()
	}

	var out proto.StoreResponse
	if localErr == nil {
		out.Stored = append(out.Stored, d.cfg.ID)
	} else {
		out.Errors = append(out.Errors, fmt.Sprintf("%s: %v", d.cfg.ID, localErr))
		d.log.Warn("chunk write failed", "chunk", id, "err", localErr)
	}
	if fwd != nil {
		res := <-results
		out.Stored = append(out.Stored, res.Stored...)
		out.Errors = append(out.Errors, res.Errors...)
	}
	status := http.StatusOK
	if len(out.Stored) == 0 {
		status = http.StatusBadGateway
		if errors.Is(localErr, ErrChecksumMismatch) || errors.Is(localErr, ErrSizeMismatch) {
			status = http.StatusBadRequest
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(out)
}

// forwarder feeds the downstream pipe but never fails the local write: if
// the next node dies mid-stream, it stops forwarding and swallows the error.
type forwarder struct {
	pw     *io.PipeWriter
	failed bool
}

func (f *forwarder) Write(p []byte) (int, error) {
	if !f.failed {
		if _, err := f.pw.Write(p); err != nil {
			f.failed = true
		}
	}
	return len(p), nil
}

// forwardChain sends the stream to the first reachable node of chain. A node
// that fails before consuming a single byte (connection refused, crashed) is
// skipped and the next one takes its place, so one dead node does not cut off
// everything behind it. Once bytes have flowed they cannot be replayed, and
// the rest of the chain is left to the master's repair loop.
func forwardChain(ctx context.Context, c *http.Client, chain []string, id proto.ChunkID, size int64, crc uint32, body io.Reader) proto.StoreResponse {
	var errs []string
	for i := range chain {
		cr := &countingReader{r: body}
		resp, err := forward(ctx, c, chain[i:], id, size, crc, cr)
		if err == nil {
			resp.Errors = append(errs, resp.Errors...)
			return resp
		}
		errs = append(errs, fmt.Sprintf("%s: %v", chain[i], err))
		if cr.n > 0 || ctx.Err() != nil {
			break
		}
	}
	return proto.StoreResponse{Errors: errs}
}

// countingReader is deliberately not an io.Closer: the HTTP transport closes
// request bodies on failure, and the shared pipe must survive a failed hop.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func forward(ctx context.Context, c *http.Client, chain []string, id proto.ChunkID, size int64, crc uint32, body io.Reader) (proto.StoreResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, chain[0]+"/v1/chunks/"+id.String(), body)
	if err != nil {
		return proto.StoreResponse{}, err
	}
	req.ContentLength = size
	req.Header.Set(proto.HeaderChecksum, proto.FormatChecksum(crc))
	if len(chain) > 1 {
		req.Header.Set(proto.HeaderPipeline, strings.Join(chain[1:], ","))
	}
	resp, err := c.Do(req)
	if err != nil {
		return proto.StoreResponse{}, err
	}
	defer resp.Body.Close()
	var out proto.StoreResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return proto.StoreResponse{}, fmt.Errorf("%s: %w", resp.Status, err)
	}
	return out, nil
}

func postJSON(ctx context.Context, c *http.Client, url string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e proto.ErrorResponse
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("%s: %s", resp.Status, e.Error)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
