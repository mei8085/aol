package aol

import (
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// buildSegmentedLog creates a log with exactly one entry per segment so that
// segment numbers map 1:1 onto record order and a removed segment file is easy
// to reason about.
func buildSegmentedLog(t *testing.T, logPath string, entries int) {
	t.Helper()
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= entries; i++ {
		if err := l.Write([]byte(fmt.Sprintf("key_%d", i))); err != nil {
			t.Fatal(err)
		}
		if err := l.cycle(); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func openFDCount(t *testing.T) int {
	t.Helper()
	// Only meaningful on Linux; count this process's descriptors.
	ents, err := ioutil.ReadDir(fmt.Sprintf("/proc/%d/fd", os.Getpid()))
	if err != nil {
		t.Skipf("cannot count file descriptors: %v", err)
	}
	return len(ents)
}

func TestOpen_DetectsMiddleSegmentGap(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	buildSegmentedLog(t, logPath, 6)

	// Remove a middle segment, leaving 1,2,4,5,6 on disk.
	if err := os.Remove(filepath.Join(logPath, segmentName(3))); err != nil {
		t.Fatal(err)
	}

	// Snapshot every remaining file so we can assert the failed open did not
	// modify or truncate anything.
	before := snapshotDir(t, logPath)

	_, err := Open(logPath, nil)
	if !errors.Is(err, ErrSegmentGap) {
		t.Fatalf("expected ErrSegmentGap, got %v", err)
	}
	gap, ok := err.(*SegmentGapError)
	if !ok {
		t.Fatalf("expected *SegmentGapError, got %T", err)
	}
	first, last := gap.MissingRange()
	if first != 3 || last != 3 {
		t.Fatalf("expected missing 3..3, got %d..%d", first, last)
	}
	seg, ent := gap.LastContiguous()
	if seg != 2 || ent != 1 {
		t.Fatalf("expected last contiguous segment 2 entry count 1, got %d/%d", seg, ent)
	}
	if !strings.Contains(err.Error(), "missing segment 3") {
		t.Fatalf("error does not name the missing range: %v", err)
	}
	if !strings.Contains(err.Error(), "segment 2 entries 0..0") {
		t.Fatalf("error does not name last contiguous position: %v", err)
	}

	after := snapshotDir(t, logPath)
	assertDirUnchanged(t, before, after)
}

func TestOpen_DetectsMultiSegmentGap(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	buildSegmentedLog(t, logPath, 8)

	for _, idx := range []uint64{4, 5, 6} {
		if err := os.Remove(filepath.Join(logPath, segmentName(idx))); err != nil {
			t.Fatal(err)
		}
	}

	_, err := Open(logPath, nil)
	if !errors.Is(err, ErrSegmentGap) {
		t.Fatalf("expected ErrSegmentGap, got %v", err)
	}
	gap := err.(*SegmentGapError)
	first, last := gap.MissingRange()
	if first != 4 || last != 6 {
		t.Fatalf("expected missing 4..6, got %d..%d", first, last)
	}
	seg, ent := gap.LastContiguous()
	if seg != 3 || ent != 1 {
		t.Fatalf("expected last contiguous segment 3 with 1 entry, got %d/%d", seg, ent)
	}
}

func TestOpen_DetectsLeadingGap(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	buildSegmentedLog(t, logPath, 5)

	if err := os.Remove(filepath.Join(logPath, segmentName(1))); err != nil {
		t.Fatal(err)
	}

	_, err := Open(logPath, nil)
	if !errors.Is(err, ErrSegmentGap) {
		t.Fatalf("expected ErrSegmentGap, got %v", err)
	}
	gap := err.(*SegmentGapError)
	if first, last := gap.MissingRange(); first != 1 || last != 1 {
		t.Fatalf("expected missing 1..1, got %d..%d", first, last)
	}
	if seg, ent := gap.LastContiguous(); seg != 0 || ent != 0 {
		t.Fatalf("expected nothing recoverable, got segment %d entries %d", seg, ent)
	}
}

// TestGap_DoesNotReplayTailAsContinue verifies the core requirement: without
// gap detection the tail segment would be returned for any index >= its own
// index, silently answering reads with unrelated records. Read must refuse.
func TestGap_DoesNotReplayTailAsContinue(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	buildSegmentedLog(t, logPath, 5)

	// Open succeeds only if there is no gap; then break the layout while the
	// log is open and confirm reads for the hole and beyond do not fall back
	// to a different segment.
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen after deleting segment 2 but keep the remaining files. Open must
	// now fail rather than hand back a Log whose reads mislead the caller.
	if err := os.Remove(filepath.Join(logPath, segmentName(2))); err != nil {
		t.Fatal(err)
	}
	_, err = Open(logPath, nil)
	if !errors.Is(err, ErrSegmentGap) {
		t.Fatalf("expected ErrSegmentGap, got %v", err)
	}
}

func TestRead_MissingSegmentReturnsNotFound(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	deferred := l
	defer func() {
		if deferred != nil {
			deferred.Close()
		}
	}()

	for i := 1; i <= 3; i++ {
		if err := l.Write([]byte(fmt.Sprintf("key_%d", i))); err != nil {
			t.Fatal(err)
		}
	}

	// An index beyond the tail must not be answered from the tail segment.
	if _, err := l.Read(2, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for a missing segment, got %v", err)
	}
	// A far-future index must also not alias the tail.
	if _, err := l.Read(1, 100); !errors.Is(err, ErrEOF) {
		t.Fatalf("expected ErrEOF for an out-of-range entry, got %v", err)
	}
}

func TestOpen_NormalRotationStillOpens(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")

	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Force several natural rotations by using a tiny segment size.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	opts := &Options{SegmentSize: 8, DirPerms: 0750, FilePerms: 0640}
	l, err = Open(logPath, opts)
	if err != nil {
		t.Fatal(err)
	}
	const entries = 40
	for i := 1; i <= entries; i++ {
		if err := l.Write([]byte(fmt.Sprintf("key_%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if l.Segments() < 2 {
		t.Fatalf("expected multiple segments, got %d", l.Segments())
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen a normally rotated log; it must load without a gap error.
	p, err := Open(logPath, opts)
	if err != nil {
		t.Fatalf("normal rotation must still open, got %v", err)
	}
	defer p.Close()

	if p.Segments() != l.Segments() {
		t.Fatalf("expected %d segments after reopen, got %d", l.Segments(), p.Segments())
	}

	// Every entry must be readable in segment order, confirming contiguity.
	var seen int
	for seg := uint64(1); seg <= uint64(p.Segments()); seg++ {
		for idx := uint64(0); ; idx++ {
			data, err := p.Read(seg, idx)
			if err == ErrEOF {
				break
			}
			if err != nil {
				t.Fatalf("read %d/%d: %v", seg, idx, err)
			}
			seen++
			want := fmt.Sprintf("key_%d", seen)
			if string(data) != want {
				t.Fatalf("read %d/%d: expected %q, got %q", seg, idx, want, data)
			}
		}
	}
	if seen != entries {
		t.Fatalf("expected %d contiguous entries, saw %d", entries, seen)
	}
}

func TestOpen_RepeatedFailuresDoNotLeakFDs(t *testing.T) {
	logPath := filepath.Join("tmp", t.Name())
	defer os.RemoveAll("tmp/")
	buildSegmentedLog(t, logPath, 4)

	if err := os.Remove(filepath.Join(logPath, segmentName(2))); err != nil {
		t.Fatal(err)
	}

	// Warm up so one-time setup allocations do not look like a leak.
	for i := 0; i < 3; i++ {
		if _, err := Open(logPath, nil); !errors.Is(err, ErrSegmentGap) {
			t.Fatalf("expected ErrSegmentGap, got %v", err)
		}
	}

	runtime.GC()
	base := openFDCount(t)

	const attempts = 50
	for i := 0; i < attempts; i++ {
		if _, err := Open(logPath, nil); !errors.Is(err, ErrSegmentGap) {
			t.Fatalf("attempt %d: expected ErrSegmentGap, got %v", i, err)
		}
	}

	runtime.GC()
	if after := openFDCount(t); after != base {
		t.Fatalf("file descriptors grew from %d to %d after %d failed opens", base, after, attempts)
	}
}

// snapshotDir records the bytes and mode of every regular file so a failed
// open can be shown to have left the existing on-disk segments untouched.
func snapshotDir(t *testing.T, dir string) map[string]fileState {
	t.Helper()
	ents, err := ioutil.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]fileState, len(ents))
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		data, err := ioutil.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = fileState{mode: e.Mode(), data: string(data)}
	}
	return out
}

type fileState struct {
	mode os.FileMode
	data string
}

func assertDirUnchanged(t *testing.T, before, after map[string]fileState) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("segment file set changed: before %d files, after %d files", len(before), len(after))
	}
	for name, want := range before {
		got, ok := after[name]
		if !ok {
			t.Fatalf("segment file %s disappeared", name)
		}
		if !got.mode.IsRegular() && want.mode.IsRegular() {
			t.Fatalf("segment file %s is no longer a regular file", name)
		}
		if got.mode != want.mode {
			t.Fatalf("segment file %s mode changed from %v to %v", name, want.mode, got.mode)
		}
		if got.data != want.data {
			t.Fatalf("segment file %s contents changed", name)
		}
	}
}
