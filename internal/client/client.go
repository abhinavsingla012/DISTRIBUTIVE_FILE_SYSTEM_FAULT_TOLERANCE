// Package client talks to the master for metadata and directly to datanodes
// for data, so file bytes never pass through the master.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

type Client struct {
	master string
	http   *http.Client
	// ChunkSize is used for new uploads.
	ChunkSize int64
	// Parallelism bounds concurrent chunk transfers.
	Parallelism int
	// Attempts bounds tries per chunk before an operation fails.
	Attempts int
	Logger   *slog.Logger
}

func New(masterURL string) *Client {
	return &Client{
		master:      strings.TrimRight(masterURL, "/"),
		http:        &http.Client{Timeout: 5 * time.Minute},
		ChunkSize:   proto.DefaultChunkSize,
		Parallelism: 8,
		Attempts:    4,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// ---------------------------------------------------------------------------
// Upload

// PutFile uploads a local file.
func (c *Client) PutFile(ctx context.Context, local, name string, overwrite bool) (int64, error) {
	f, err := os.Open(local)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !st.Mode().IsRegular() {
		return 0, fmt.Errorf("%s is not a regular file", local)
	}
	return st.Size(), c.Put(ctx, name, f, st.Size(), overwrite)
}

// Put uploads size bytes from r as file name. The file becomes visible
// atomically when the master commits it; until then readers see the old
// version (or nothing), never a partial upload.
func (c *Client) Put(ctx context.Context, name string, r io.ReaderAt, size int64, overwrite bool) error {
	if err := proto.ValidateName(name); err != nil {
		return err
	}
	if c.ChunkSize <= 0 || c.ChunkSize > proto.MaxChunkSize {
		return fmt.Errorf("chunk size must be in (0, %d]", proto.MaxChunkSize)
	}
	if !overwrite {
		// Fail fast instead of uploading everything only to have the commit
		// refused. The master still enforces this atomically at commit time.
		if _, err := c.Stat(ctx, name); err == nil {
			return fmt.Errorf("file %q already exists (use overwrite)", name)
		} else if !IsNotFound(err) {
			return err
		}
	}
	n := int((size + c.ChunkSize - 1) / c.ChunkSize)
	chunks := make([]proto.ChunkInfo, n)

	err := c.parallel(ctx, n, c.ChunkSize, func(ctx context.Context, i int, buf []byte) error {
		off := int64(i) * c.ChunkSize
		ln := min(c.ChunkSize, size-off)
		buf = buf[:ln]
		if _, err := r.ReadAt(buf, off); err != nil && !(errors.Is(err, io.EOF) && int64(len(buf)) == ln) {
			return fmt.Errorf("read chunk %d: %w", i, err)
		}
		ci, err := c.putChunk(ctx, buf)
		if err != nil {
			return fmt.Errorf("chunk %d: %w", i, err)
		}
		chunks[i] = ci
		return nil
	})
	if err != nil {
		return err
	}
	return c.call(ctx, http.MethodPost, "/v1/commit", proto.CommitRequest{
		Name: name, Size: size, ChunkSize: c.ChunkSize, Chunks: chunks, Overwrite: overwrite,
	}, nil)
}

func (c *Client) putChunk(ctx context.Context, data []byte) (proto.ChunkInfo, error) {
	crc := proto.Checksum(data)
	var exclude []string
	var lastErr error
	for attempt := 0; attempt < c.Attempts; attempt++ {
		if attempt > 0 {
			if err := sleep(ctx, backoff(attempt)); err != nil {
				return proto.ChunkInfo{}, err
			}
		}
		var alloc proto.AllocateResponse
		if err := c.call(ctx, http.MethodPost, "/v1/allocate", proto.AllocateRequest{Exclude: exclude, Size: int64(len(data))}, &alloc); err != nil {
			lastErr = err
			continue
		}
		stored, err := c.writePipeline(ctx, alloc, data, crc)
		if len(stored) >= alloc.MinReplicas {
			if len(stored) < len(alloc.Replicas) {
				c.Logger.Warn("chunk under-replicated at write time; master will repair",
					"chunk", alloc.Chunk, "stored", len(stored), "wanted", len(alloc.Replicas))
			}
			ci := proto.ChunkInfo{ID: alloc.Chunk, Size: int64(len(data)), Checksum: crc}
			for _, id := range stored {
				ci.Replicas = append(ci.Replicas, proto.Node{ID: id})
			}
			return ci, nil
		}
		// Not enough copies. Steer the next allocation away from every node
		// that did not store the chunk.
		if err == nil {
			err = fmt.Errorf("stored on %d of %d nodes, need %d", len(stored), len(alloc.Replicas), alloc.MinReplicas)
		}
		lastErr = err
		for _, r := range alloc.Replicas {
			if !contains(stored, r.ID) && !contains(exclude, r.ID) {
				exclude = append(exclude, r.ID)
			}
		}
		c.Logger.Warn("chunk write failed, retrying on other nodes", "chunk", alloc.Chunk, "err", err, "exclude", exclude)
	}
	return proto.ChunkInfo{}, fmt.Errorf("giving up after %d attempts: %w", c.Attempts, lastErr)
}

// writePipeline sends the chunk to the first replica, which forwards it down
// the chain. If the head cannot be reached at all, the next replica becomes
// the head: the client holds the bytes in memory, so resending is free.
func (c *Client) writePipeline(ctx context.Context, alloc proto.AllocateResponse, data []byte, crc uint32) ([]string, error) {
	if len(alloc.Replicas) == 0 {
		return nil, errors.New("master returned no replicas")
	}
	var errs []string
	for i := range alloc.Replicas {
		stored, err := c.sendChain(ctx, alloc.Chunk, alloc.Replicas[i:], data, crc)
		if err == nil {
			if len(errs) > 0 {
				return stored, errors.New(strings.Join(errs, "; "))
			}
			return stored, nil
		}
		errs = append(errs, err.Error())
		if ctx.Err() != nil {
			break
		}
	}
	return nil, errors.New(strings.Join(errs, "; "))
}

// sendChain returns an error only if the head itself failed; failures further
// down the chain show up as a shorter stored list.
func (c *Client) sendChain(ctx context.Context, id proto.ChunkID, chain []proto.Node, data []byte, crc uint32) ([]string, error) {
	head := chain[0]
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, head.Addr+"/v1/chunks/"+id.String(), bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set(proto.HeaderChecksum, proto.FormatChecksum(crc))
	var rest []string
	for _, r := range chain[1:] {
		rest = append(rest, r.Addr)
	}
	if len(rest) > 0 {
		req.Header.Set(proto.HeaderPipeline, strings.Join(rest, ","))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", head.ID, err)
	}
	defer resp.Body.Close()
	var out proto.StoreResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%s: %s", head.ID, resp.Status)
	}
	if len(out.Stored) == 0 {
		return nil, fmt.Errorf("%s: %s", head.ID, strings.Join(out.Errors, "; "))
	}
	if len(out.Errors) > 0 {
		c.Logger.Warn("pipeline partially failed", "chunk", id, "errors", out.Errors)
	}
	return out.Stored, nil
}

// ---------------------------------------------------------------------------
// Download

// GetFile downloads a file to local. It writes to a temporary file and
// renames it at the end, so local is never left half-written.
func (c *Client) GetFile(ctx context.Context, name, local string) (int64, error) {
	dir := filepath.Dir(local)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(local)+".part-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	size, err := c.Get(ctx, name, tmp)
	if err != nil {
		tmp.Close()
		return 0, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	return size, os.Rename(tmp.Name(), local)
}

// Get writes file name into w. Every chunk is checksummed against the value
// recorded at upload time; a replica that fails the check (or does not
// answer) is skipped in favour of the next one and reported to the master.
func (c *Client) Get(ctx context.Context, name string, w io.WriterAt) (int64, error) {
	fi, err := c.Stat(ctx, name)
	if err != nil {
		return 0, err
	}
	offsets := make([]int64, len(fi.Chunks))
	var off int64
	for i, ch := range fi.Chunks {
		offsets[i] = off
		off += ch.Size
	}
	err = c.parallel(ctx, len(fi.Chunks), fi.ChunkSize, func(ctx context.Context, i int, buf []byte) error {
		ch := fi.Chunks[i]
		var lastErr error
		for attempt := 0; attempt < c.Attempts; attempt++ {
			if attempt > 0 {
				// Replicas may have moved (re-replication) since the lookup.
				if err := sleep(ctx, backoff(attempt)); err != nil {
					return err
				}
				fresh, err := c.Stat(ctx, name)
				if err != nil {
					return err
				}
				if len(fresh.Chunks) != len(fi.Chunks) || fresh.Chunks[i].ID != ch.ID {
					return fmt.Errorf("%s was overwritten during download", name)
				}
				ch = fresh.Chunks[i]
			}
			data, err := c.readChunk(ctx, ch, buf)
			if err == nil {
				_, err = w.WriteAt(data, offsets[i])
				return err
			}
			lastErr = err
		}
		return fmt.Errorf("chunk %d (%s): %w", i, ch.ID, lastErr)
	})
	if err != nil {
		return 0, err
	}
	return fi.Size, nil
}

func (c *Client) readChunk(ctx context.Context, ch proto.ChunkInfo, buf []byte) ([]byte, error) {
	if len(ch.Replicas) == 0 {
		return nil, errors.New("no live replica")
	}
	if ch.Size < 0 || ch.Size > int64(len(buf)) {
		return nil, fmt.Errorf("chunk size %d exceeds the file's chunk size %d", ch.Size, len(buf))
	}
	buf = buf[:ch.Size]
	var errs []string
	for _, r := range ch.Replicas {
		err := c.readFrom(ctx, r, ch, buf)
		if err == nil {
			return buf, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		errs = append(errs, fmt.Sprintf("%s: %v", r.ID, err))
		if errors.Is(err, errCorrupt) {
			c.Logger.Warn("corrupt replica detected, reporting to master", "chunk", ch.ID, "node", r.ID)
			_ = c.call(ctx, http.MethodPost, "/v1/bad-replica", proto.BadReplicaRequest{Chunk: ch.ID, NodeID: r.ID}, nil)
		}
	}
	return nil, errors.New(strings.Join(errs, "; "))
}

var errCorrupt = errors.New("checksum mismatch")

func (c *Client) readFrom(ctx context.Context, r proto.Node, ch proto.ChunkInfo, buf []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.Addr+"/v1/chunks/"+ch.ID.String(), nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		return err
	}
	if proto.Checksum(buf) != ch.Checksum {
		return errCorrupt
	}
	return nil
}

// ---------------------------------------------------------------------------
// Metadata

func (c *Client) Stat(ctx context.Context, name string) (proto.FileInfo, error) {
	var fi proto.FileInfo
	err := c.call(ctx, http.MethodGet, "/v1/file?name="+url.QueryEscape(name), nil, &fi)
	return fi, err
}

func (c *Client) List(ctx context.Context, prefix string) ([]proto.FileInfo, error) {
	var out proto.ListResponse
	err := c.call(ctx, http.MethodGet, "/v1/files?prefix="+url.QueryEscape(prefix), nil, &out)
	return out.Files, err
}

func (c *Client) Delete(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/file?name="+url.QueryEscape(name), nil, nil)
}

func (c *Client) Status(ctx context.Context) (proto.ClusterStatus, error) {
	var st proto.ClusterStatus
	err := c.call(ctx, http.MethodGet, "/v1/status", nil, &st)
	return st, err
}

// Error is a non-2xx answer from the master.
type Error struct {
	Status int
	Msg    string
}

func (e *Error) Error() string { return e.Msg }

// IsNotFound reports whether err is a 404 from the master.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.master+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("master: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e proto.ErrorResponse
		json.NewDecoder(resp.Body).Decode(&e)
		if e.Error == "" {
			e.Error = resp.Status
		}
		return &Error{Status: resp.StatusCode, Msg: e.Error}
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// ---------------------------------------------------------------------------
// helpers

// parallel runs fn for 0..n-1 on at most Parallelism goroutines. Each worker
// owns one bufSize buffer, so memory stays at Parallelism*bufSize no matter
// how large the file is. The first error cancels the rest.
func (c *Client) parallel(ctx context.Context, n int, bufSize int64, fn func(ctx context.Context, i int, buf []byte) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work := make(chan int)
	var (
		wg       sync.WaitGroup
		once     sync.Once
		firstErr error
	)
	workers := max(1, min(c.Parallelism, n))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buf []byte
			for i := range work {
				if buf == nil {
					buf = make([]byte, bufSize)
				}
				if err := fn(ctx, i, buf); err != nil {
					once.Do(func() { firstErr = err; cancel() })
				}
			}
		}()
	}
feed:
	for i := 0; i < n; i++ {
		select {
		case work <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func backoff(attempt int) time.Duration {
	return time.Duration(1<<min(attempt, 5)) * 100 * time.Millisecond
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}
