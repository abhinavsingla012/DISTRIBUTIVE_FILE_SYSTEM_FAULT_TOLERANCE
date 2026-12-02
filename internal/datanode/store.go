package datanode

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

// Store keeps chunks on local disk. Each chunk is one self-describing file:
//
//	offset 0  : magic "DFC1"
//	offset 4  : CRC-32C of the payload (big endian)
//	offset 8  : payload length (big endian)
//	offset 16 : payload
//
// Files are written to tmp/, fsynced, then renamed into chunks/, so a crash
// can never leave a half-written chunk under its real name. The rename is the
// commit point.
type Store struct {
	dir string

	mu     sync.RWMutex
	chunks map[proto.ChunkID]chunkEntry
	used   int64
}

type chunkEntry struct {
	size int64
	crc  uint32
}

const headerSize = 16

var magic = [4]byte{'D', 'F', 'C', '1'}

var (
	ErrNotFound         = errors.New("chunk not found")
	ErrChecksumMismatch = errors.New("checksum mismatch")
	ErrSizeMismatch     = errors.New("size mismatch")
)

// OpenStore indexes the chunks already on disk. It reads only headers; full
// verification is the scrubber's job.
func OpenStore(dir string) (*Store, error) {
	for _, sub := range []string{"chunks", "tmp", "corrupt"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, err
		}
	}
	// Leftovers from writes interrupted by a crash.
	if ents, err := os.ReadDir(filepath.Join(dir, "tmp")); err == nil {
		for _, e := range ents {
			os.Remove(filepath.Join(dir, "tmp", e.Name()))
		}
	}
	s := &Store{dir: dir, chunks: make(map[proto.ChunkID]chunkEntry)}
	err := filepath.WalkDir(filepath.Join(dir, "chunks"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		id, perr := proto.ParseChunkID(strings.TrimSuffix(d.Name(), ".chunk"))
		if perr != nil {
			return nil // not ours
		}
		e, herr := readHeader(path)
		if herr != nil {
			s.quarantineFile(path, id)
			return nil
		}
		s.chunks[id] = e
		s.used += e.size
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

func readHeader(path string) (chunkEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return chunkEntry{}, err
	}
	defer f.Close()
	var h [headerSize]byte
	if _, err := io.ReadFull(f, h[:]); err != nil {
		return chunkEntry{}, err
	}
	if [4]byte(h[:4]) != magic {
		return chunkEntry{}, errors.New("bad magic")
	}
	e := chunkEntry{crc: binary.BigEndian.Uint32(h[4:8]), size: int64(binary.BigEndian.Uint64(h[8:16]))}
	st, err := f.Stat()
	if err != nil {
		return chunkEntry{}, err
	}
	if st.Size() != headerSize+e.size {
		return chunkEntry{}, fmt.Errorf("file is %d bytes, header says %d", st.Size(), headerSize+e.size)
	}
	return e, nil
}

func (s *Store) path(id proto.ChunkID) string {
	h := id.String()
	return filepath.Join(s.dir, "chunks", h[:2], h+".chunk")
}

// Write stores exactly size bytes from r as chunk id, and only if their
// CRC-32C equals crc. A chunk that fails the check is never made visible, so
// corruption that happened on the wire cannot enter the system.
func (s *Store) Write(id proto.ChunkID, size int64, crc uint32, r io.Reader) error {
	if size < 0 || size > proto.MaxChunkSize {
		return fmt.Errorf("invalid chunk size %d", size)
	}
	s.mu.RLock()
	existing, ok := s.chunks[id]
	s.mu.RUnlock()
	if ok {
		// Chunks are immutable, so a second write of the same ID must carry
		// the same bytes; accepting it makes retries idempotent.
		if existing.size != size || existing.crc != crc {
			return fmt.Errorf("chunk %s already exists with different content", id)
		}
		_, err := io.Copy(io.Discard, io.LimitReader(r, size))
		return err
	}

	tmp, err := os.CreateTemp(filepath.Join(s.dir, "tmp"), id.String()+"-*")
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()

	var h [headerSize]byte
	copy(h[:4], magic[:])
	binary.BigEndian.PutUint32(h[4:8], crc)
	binary.BigEndian.PutUint64(h[8:16], uint64(size))
	bw := bufio.NewWriterSize(tmp, 256<<10)
	if _, err := bw.Write(h[:]); err != nil {
		return err
	}
	sum := proto.NewCRC()
	n, err := io.Copy(io.MultiWriter(bw, sum), io.LimitReader(r, size))
	if err != nil {
		return err
	}
	if n != size {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrSizeMismatch, n, size)
	}
	if sum.Sum() != crc {
		return fmt.Errorf("%w: got %s, want %s", ErrChecksumMismatch, proto.FormatChecksum(sum.Sum()), proto.FormatChecksum(crc))
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	final := s.path(id)
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		return err
	}
	committed = true
	if err := syncDir(filepath.Dir(final)); err != nil {
		return err
	}

	s.mu.Lock()
	if _, dup := s.chunks[id]; !dup {
		s.chunks[id] = chunkEntry{size: size, crc: crc}
		s.used += size
	}
	s.mu.Unlock()
	return nil
}

// Open returns a reader positioned at the chunk's payload, plus its size and
// stored checksum. The caller must close it.
func (s *Store) Open(id proto.ChunkID) (*os.File, int64, uint32, error) {
	s.mu.RLock()
	e, ok := s.chunks[id]
	s.mu.RUnlock()
	if !ok {
		return nil, 0, 0, ErrNotFound
	}
	f, err := os.Open(s.path(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.forget(id)
			return nil, 0, 0, ErrNotFound
		}
		return nil, 0, 0, err
	}
	if _, err := f.Seek(headerSize, io.SeekStart); err != nil {
		f.Close()
		return nil, 0, 0, err
	}
	return f, e.size, e.crc, nil
}

func (s *Store) Has(id proto.ChunkID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.chunks[id]
	return ok
}

func (s *Store) Delete(id proto.ChunkID) error {
	if !s.forget(id) {
		return nil
	}
	err := os.Remove(s.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *Store) forget(id proto.ChunkID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.chunks[id]
	if ok {
		delete(s.chunks, id)
		s.used -= e.size
	}
	return ok
}

// Verify re-reads a chunk and checks it against its stored checksum. A
// corrupt chunk is moved to corrupt/ (kept for forensics, never served) and
// dropped from the index, so the next block report omits it and the master
// re-replicates from a healthy copy.
func (s *Store) Verify(id proto.ChunkID) (bool, error) {
	f, size, crc, err := s.Open(id)
	if err != nil {
		return false, err
	}
	sum := proto.NewCRC()
	n, err := io.Copy(sum, f)
	f.Close()
	if err != nil {
		return false, err
	}
	if n == size && sum.Sum() == crc {
		return true, nil
	}
	s.quarantineFile(s.path(id), id)
	return false, nil
}

func (s *Store) quarantineFile(path string, id proto.ChunkID) {
	s.forget(id)
	dst := filepath.Join(s.dir, "corrupt", filepath.Base(path))
	if err := os.Rename(path, dst); err != nil {
		os.Remove(path)
	}
}

// List returns every chunk ID held, sorted.
func (s *Store) List() []proto.ChunkID {
	s.mu.RLock()
	out := make([]proto.ChunkID, 0, len(s.chunks))
	for id := range s.chunks {
		out = append(out, id)
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (s *Store) Used() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.used
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
