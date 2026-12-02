package master

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func put(name string) walRecord {
	return walRecord{Op: recPut, File: &fileMeta{Name: name, Size: 1, ChunkSize: 1, Created: time.Now().UTC(),
		Chunks: []chunkMeta{{ID: 1, Size: 1}}}}
}

func names(files map[string]*fileMeta) string {
	var out []string
	for n := range files {
		out = append(out, n)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

func TestJournalReplay(t *testing.T) {
	dir := t.TempDir()
	j, _, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []walRecord{put("a"), put("b"), {Op: recDelete, Name: "a"}, put("c")} {
		if err := j.append(r); err != nil {
			t.Fatal(err)
		}
	}
	j.close()

	_, files, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(files); got != "b,c" {
		t.Fatalf("recovered %q, want b,c", got)
	}
}

func TestJournalTruncatesTornTail(t *testing.T) {
	for _, tail := range []string{
		`0badc0de {"seq":3,"op":"put"`, // crash mid-line, no newline
		"deadbeef {\"seq\":3}\n",       // complete line, wrong checksum
	} {
		dir := t.TempDir()
		j, _, _ := openJournal(dir)
		j.append(put("a"))
		j.append(put("b"))
		j.close()
		f, _ := os.OpenFile(filepath.Join(dir, walName), os.O_APPEND|os.O_WRONLY, 0)
		f.WriteString(tail)
		f.Close()

		j, files, err := openJournal(dir)
		if err != nil {
			t.Fatalf("tail %q: %v", tail, err)
		}
		if got := names(files); got != "a,b" {
			t.Fatalf("recovered %q", got)
		}
		// New appends land after the valid prefix and survive a reopen.
		if err := j.append(put("c")); err != nil {
			t.Fatal(err)
		}
		j.close()
		if _, files, _ = openJournal(dir); names(files) != "a,b,c" {
			t.Fatalf("after append: %q", names(files))
		}
	}
}

func TestJournalRefusesMidLogCorruption(t *testing.T) {
	dir := t.TempDir()
	j, _, _ := openJournal(dir)
	j.append(put("a"))
	j.append(put("b"))
	j.close()
	path := filepath.Join(dir, walName)
	b, _ := os.ReadFile(path)
	b[20] ^= 0xff // inside the first record
	os.WriteFile(path, b, 0o644)
	if _, _, err := openJournal(dir); err == nil {
		t.Fatal("expected an error for corruption in the middle of the log")
	}
}

func TestCheckpointThenReplay(t *testing.T) {
	dir := t.TempDir()
	j, files, _ := openJournal(dir)
	for _, r := range []walRecord{put("a"), put("b")} {
		j.append(r)
		apply(files, r)
	}
	if err := j.checkpoint(files); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(filepath.Join(dir, walName)); st.Size() != 0 {
		t.Fatalf("wal not truncated: %d bytes", st.Size())
	}
	r := walRecord{Op: recDelete, Name: "a"}
	j.append(r)
	j.close()

	_, files, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(files); got != "b" {
		t.Fatalf("recovered %q, want b", got)
	}
}

func TestCrashBetweenSnapshotAndTruncate(t *testing.T) {
	// Simulate: snapshot renamed into place, crash before the WAL was
	// truncated. Replay must skip the records the snapshot already covers.
	dir := t.TempDir()
	j, files, _ := openJournal(dir)
	for _, r := range []walRecord{put("a"), {Op: recDelete, Name: "a"}, put("a")} {
		j.append(r)
		apply(files, r)
	}
	walCopy, _ := os.ReadFile(filepath.Join(dir, walName))
	j.checkpoint(files)
	j.close()
	os.WriteFile(filepath.Join(dir, walName), walCopy, 0o644)

	j, files, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(files); got != "a" {
		t.Fatalf("recovered %q, want a", got)
	}
	if j.seq != 3 {
		t.Fatalf("seq = %d, want 3", j.seq)
	}
}
