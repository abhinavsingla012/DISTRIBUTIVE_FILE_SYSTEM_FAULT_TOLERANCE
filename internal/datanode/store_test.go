package datanode

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/abhinavsingla012/distributive_file_system_fault_tolerance/internal/proto"
)

func TestStoreWriteReadReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("hello, chunk")
	if err := s.Write(7, int64(len(data)), proto.Checksum(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	// Idempotent retry of the same chunk.
	if err := s.Write(7, int64(len(data)), proto.Checksum(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}

	s2, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	f, size, crc, err := s2.Open(7)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, _ := io.ReadAll(f)
	if !bytes.Equal(got, data) || size != int64(len(data)) || crc != proto.Checksum(data) || s2.Used() != size {
		t.Fatalf("reopened store returned %q size=%d", got, size)
	}
}

func TestStoreRejectsBadChecksumAndShortBody(t *testing.T) {
	s, _ := OpenStore(t.TempDir())
	data := []byte("payload")
	err := s.Write(1, int64(len(data)), proto.Checksum(data)^1, bytes.NewReader(data))
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("err = %v", err)
	}
	err = s.Write(2, 100, proto.Checksum(data), bytes.NewReader(data))
	if !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("err = %v", err)
	}
	if len(s.List()) != 0 {
		t.Fatal("a rejected chunk became visible")
	}
	if ents, _ := os.ReadDir(filepath.Join(s.dir, "tmp")); len(ents) != 0 {
		t.Fatalf("temp files left behind: %d", len(ents))
	}
}

func TestStoreQuarantinesCorruptChunks(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenStore(dir)
	data := bytes.Repeat([]byte("x"), 1000)
	s.Write(3, int64(len(data)), proto.Checksum(data), bytes.NewReader(data))
	s.Write(4, int64(len(data)), proto.Checksum(data), bytes.NewReader(data))

	// Flip a payload bit in chunk 3; truncate chunk 4 (a torn file).
	p3, p4 := s.path(3), s.path(4)
	b, _ := os.ReadFile(p3)
	b[500] ^= 1
	os.WriteFile(p3, b, 0o644)
	os.Truncate(p4, 100)

	// Verify catches the bit flip.
	if ok, err := s.Verify(3); ok || err != nil {
		t.Fatalf("verify(3) = %v, %v", ok, err)
	}
	if s.Has(3) {
		t.Fatal("corrupt chunk still indexed")
	}
	// The header/size check at startup catches the torn file.
	s2, _ := OpenStore(dir)
	if s2.Has(4) {
		t.Fatal("torn chunk indexed after reopen")
	}
	ents, _ := os.ReadDir(filepath.Join(dir, "corrupt"))
	if len(ents) != 2 {
		t.Fatalf("%d files quarantined, want 2", len(ents))
	}
}
