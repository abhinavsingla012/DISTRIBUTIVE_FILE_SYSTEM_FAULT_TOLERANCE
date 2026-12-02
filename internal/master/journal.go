package master

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"time"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

// The journal makes the namespace (which files exist and which chunks they
// are made of) survive master crashes. It is a classic write-ahead log plus
// checkpoint:
//
//   - Every mutation is appended to wal.log and fsynced BEFORE it is applied
//     in memory and acknowledged, so an acknowledged write is never lost.
//   - Each line is "<crc32c hex> <json>\n". A crash mid-append leaves a torn
//     last line; replay detects it (missing newline or bad CRC) and truncates
//     it. That write was never acknowledged, so dropping it is correct.
//   - Every checkpointEvery records the whole namespace is written to
//     snapshot.json (temp file + fsync + rename, so it is atomic) and the WAL
//     is truncated. Records carry a sequence number and replay skips those
//     already covered by the snapshot, so a crash between the snapshot rename
//     and the WAL truncation is harmless.
//
// Chunk *locations* are deliberately not journaled: datanodes are the source
// of truth for what they hold and re-report it on every heartbeat.

const (
	walName      = "wal.log"
	snapshotName = "snapshot.json"
)

type chunkMeta struct {
	ID       proto.ChunkID `json:"id"`
	Size     int64         `json:"size"`
	Checksum uint32        `json:"checksum"`
}

type fileMeta struct {
	Name      string      `json:"name"`
	Size      int64       `json:"size"`
	ChunkSize int64       `json:"chunk_size"`
	Created   time.Time   `json:"created"`
	Chunks    []chunkMeta `json:"chunks"`
}

type recordOp string

const (
	recPut    recordOp = "put"
	recDelete recordOp = "delete"
)

type walRecord struct {
	Seq  uint64    `json:"seq"`
	Op   recordOp  `json:"op"`
	File *fileMeta `json:"file,omitempty"`
	Name string    `json:"name,omitempty"`
}

type snapshot struct {
	Seq   uint64      `json:"seq"`
	Files []*fileMeta `json:"files"`
}

type journal struct {
	dir     string
	f       *os.File
	seq     uint64
	records int
}

var walCRC = crc32.MakeTable(crc32.Castagnoli)

// openJournal loads the snapshot, replays the WAL on top of it and returns
// the recovered namespace with the journal ready for appends.
func openJournal(dir string) (*journal, map[string]*fileMeta, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	files := make(map[string]*fileMeta)
	j := &journal{dir: dir}

	if b, err := os.ReadFile(filepath.Join(dir, snapshotName)); err == nil {
		var s snapshot
		if err := json.Unmarshal(b, &s); err != nil {
			return nil, nil, fmt.Errorf("snapshot is corrupt: %w", err)
		}
		for _, f := range s.Files {
			files[f.Name] = f
		}
		j.seq = s.Seq
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}

	walPath := filepath.Join(dir, walName)
	data, err := os.ReadFile(walPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	good, err := replay(data, j, files)
	if err != nil {
		return nil, nil, err
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, err
	}
	if good < len(data) {
		// Torn tail from a crash mid-append: cut it off.
		if err := f.Truncate(int64(good)); err != nil {
			f.Close()
			return nil, nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, nil, err
		}
	}
	if _, err := f.Seek(int64(good), 0); err != nil {
		f.Close()
		return nil, nil, err
	}
	j.f = f
	return j, files, nil
}

// replay applies every valid record in data and returns the length of the
// valid prefix. A bad record is tolerated only as the final line (a torn
// write); corruption in the middle of the log is reported as an error
// because silently skipping it would resurrect or lose files.
func replay(data []byte, j *journal, files map[string]*fileMeta) (int, error) {
	off := 0
	for off < len(data) {
		nl := bytes.IndexByte(data[off:], '\n')
		if nl < 0 {
			return off, nil // torn tail without newline
		}
		line := data[off : off+nl]
		next := off + nl + 1
		rec, err := decodeRecord(line)
		if err != nil {
			if next >= len(data) {
				return off, nil // torn last line
			}
			return 0, fmt.Errorf("wal corrupt at byte %d: %w", off, err)
		}
		if rec.Seq > j.seq {
			apply(files, rec)
			j.seq = rec.Seq
			j.records++
		}
		off = next
	}
	return off, nil
}

func decodeRecord(line []byte) (walRecord, error) {
	var rec walRecord
	sp := bytes.IndexByte(line, ' ')
	if sp != 8 {
		return rec, errors.New("missing checksum")
	}
	want, err := proto.ParseChecksum(string(line[:8]))
	if err != nil {
		return rec, err
	}
	body := line[9:]
	if crc32.Checksum(body, walCRC) != want {
		return rec, errors.New("checksum mismatch")
	}
	if err := json.Unmarshal(body, &rec); err != nil {
		return rec, err
	}
	return rec, nil
}

func apply(files map[string]*fileMeta, rec walRecord) {
	switch rec.Op {
	case recPut:
		files[rec.File.Name] = rec.File
	case recDelete:
		delete(files, rec.Name)
	}
}

// append durably writes rec. It returns only after fsync.
func (j *journal) append(rec walRecord) error {
	rec.Seq = j.seq + 1
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line := make([]byte, 0, len(body)+10)
	line = append(line, proto.FormatChecksum(crc32.Checksum(body, walCRC))...)
	line = append(line, ' ')
	line = append(line, body...)
	line = append(line, '\n')
	if _, err := j.f.Write(line); err != nil {
		return err
	}
	if err := j.f.Sync(); err != nil {
		return err
	}
	j.seq = rec.Seq
	j.records++
	return nil
}

// checkpoint writes the full namespace to the snapshot and empties the WAL.
func (j *journal) checkpoint(files map[string]*fileMeta) error {
	s := snapshot{Seq: j.seq, Files: make([]*fileMeta, 0, len(files))}
	for _, f := range files {
		s.Files = append(s.Files, f)
	}
	if err := writeFileAtomic(filepath.Join(j.dir, snapshotName), func(w *bufio.Writer) error {
		return json.NewEncoder(w).Encode(s)
	}); err != nil {
		return err
	}
	if err := j.f.Truncate(0); err != nil {
		return err
	}
	if _, err := j.f.Seek(0, 0); err != nil {
		return err
	}
	if err := j.f.Sync(); err != nil {
		return err
	}
	j.records = 0
	return nil
}

func (j *journal) close() error { return j.f.Close() }

// writeFileAtomic writes a file so that readers see either the old or the
// new content, never a mix, even across a power loss.
func writeFileAtomic(path string, fill func(*bufio.Writer) error) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	w := bufio.NewWriter(tmp)
	if err := fill(w); err != nil {
		tmp.Close()
		return err
	}
	if err := w.Flush(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// syncDir makes a rename durable: the rename lives in the directory entry,
// which has its own fsync.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
