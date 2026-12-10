package aol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// readAllOrdered reads every record from every segment of an open Log,
// concatenating segments in index order and entries in position order.
func readAllOrdered(t *testing.T, l *Log) []string {
	t.Helper()
	var got []string
	segs := l.Segments()
	for sid := uint64(1); sid <= uint64(segs); sid++ {
		for j := uint64(0); ; j++ {
			data, err := l.Read(sid, j)
			if err != nil {
				if errors.Is(err, ErrEOF) {
					break
				}
				t.Fatalf("Read(segment=%d, index=%d): %v", sid, j, err)
			}
			got = append(got, string(data))
		}
	}
	return got
}

func expectedSeq(prefix string, n int) []string {
	want := make([]string, n)
	for i := 1; i <= n; i++ {
		want[i-1] = fmt.Sprintf("%s:%06d", prefix, i)
	}
	return want
}

func assertSeq(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		limit := len(got)
		if limit > len(want) {
			limit = len(want)
		}
		for i := 0; i < limit; i++ {
			if got[i] != want[i] {
				t.Fatalf("record %d mismatch: got %q want %q (lengths got=%d want=%d)",
					i+1, got[i], want[i], len(got), len(want))
			}
		}
		t.Fatalf("record count mismatch: got %d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d out of order: got %q want %q", i+1, got[i], want[i])
		}
	}
}

// TestWriteOwnership_SecondOpenRejected verifies that a second Open of a
// directory already owned by a live Log fails with ErrLocked, that repeated
// attempts keep failing cleanly, and that after Close a new writer continues
// the persistent tail in order.
func TestWriteOwnership_SecondOpenRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")

	l1, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if err := l1.Write([]byte("owner-1")); err != nil {
		t.Fatalf("first write: %v", err)
	}

	for attempt := 2; attempt <= 3; attempt++ {
		_, err := Open(dir, nil)
		if !errors.Is(err, ErrLocked) {
			t.Fatalf("attempt %d: Open error = %v, want ErrLocked", attempt, err)
		}
	}

	// Rejected contenders must not disturb the valid writer: it can still
	// append and its acknowledgements remain ordered.
	if err := l1.Write([]byte("owner-2")); err != nil {
		t.Fatalf("holder write after contention: %v", err)
	}

	if err := l1.Close(); err != nil {
		t.Fatalf("Close owner: %v", err)
	}

	// The lock must be gone after Close; a new writer must attach to the
	// existing tail instead of truncating or recreating it.
	l2, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	assertSeq(t, readAllOrdered(t, l2), []string{"owner-1", "owner-2"})
	for i := 3; i <= 5; i++ {
		if err := l2.Write([]byte(fmt.Sprintf("owner-%d", i))); err != nil {
			t.Fatalf("append owner-%d: %v", i, err)
		}
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("Close second owner: %v", err)
	}

	l3, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("final reopen: %v", err)
	}
	defer l3.Close()
	assertSeq(t, readAllOrdered(t, l3), []string{
		"owner-1", "owner-2", "owner-3", "owner-4", "owner-5",
	})
}

// TestWriteOwnership_ConcurrentOpenSingleWinner races many goroutines at a
// fresh directory: exactly one Open wins the ownership lock; every other
// attempt fails with ErrLocked and no other error. The winner's records
// survive a close/reopen in order.
func TestWriteOwnership_ConcurrentOpenSingleWinner(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")

	const contenders = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winner *Log
	locked := 0
	otherErr := 0
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l, err := Open(dir, nil)
			if err == nil {
				mu.Lock()
				winner = l
				mu.Unlock()
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if errors.Is(err, ErrLocked) {
				locked++
			} else {
				otherErr++
				t.Errorf("unexpected Open error: %v", err)
			}
		}()
	}
	wg.Wait()

	if winner == nil {
		t.Fatalf("no Open won the race (locked=%d other=%d)", locked, otherErr)
	}
	if locked != contenders-1 {
		t.Fatalf("locked failures = %d, want %d (other errors=%d)", locked, contenders-1, otherErr)
	}

	for i := 1; i <= 60; i++ {
		if err := winner.Write([]byte(fmt.Sprintf("W:%06d", i))); err != nil {
			t.Fatalf("winner write %d: %v", i, err)
		}
	}
	if err := winner.Close(); err != nil {
		t.Fatalf("winner Close: %v", err)
	}

	l, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("reopen after race: %v", err)
	}
	defer l.Close()
	assertSeq(t, readAllOrdered(t, l), expectedSeq("W", 60))
}

// TestWriteOwnership_MultiProcessContention exercises the real process
// boundary: a re-executed test-binary helper owns the directory (and rotates
// segments because SegmentSize is tiny), an in-process Open and a second
// helper process are both rejected with ErrLocked, and once the holder exits
// a new writer continues the rotated persistent tail in exact order.
func TestWriteOwnership_MultiProcessContention(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")

	holder := exec.Command(os.Args[0], "-test.run=^TestWriteOwnershipHelperProcess$")
	holder.Env = append(os.Environ(),
		"AOL_FIX_HELPER=hold",
		"AOL_FIX_DIR="+dir,
		"AOL_FIX_N=40",
		"AOL_FIX_SEG=64",
		"AOL_FIX_HOLD=6s",
	)
	stdout, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var holderStderr strings.Builder
	holder.Stderr = &holderStderr
	if err := holder.Start(); err != nil {
		t.Fatalf("start holder helper: %v", err)
	}

	ready := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "AOL_FIX_HELPER_READY") {
				close(ready)
				return
			}
		}
		close(ready)
	}()
	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		_ = holder.Process.Kill()
		t.Fatalf("holder helper never signaled ready; stderr=%s", holderStderr.String())
	}

	// Contender inside the test process conflicts with the child's flock.
	if _, err := Open(dir, nil); !errors.Is(err, ErrLocked) {
		t.Fatalf("in-process contender Open error = %v, want ErrLocked", err)
	}

	// A separate contender process must be rejected at Open and exit non-zero
	// without having created any segment of its own.
	probe := exec.Command(os.Args[0], "-test.run=^TestWriteOwnershipHelperProcess$")
	probe.Env = append(os.Environ(),
		"AOL_FIX_HELPER=probe",
		"AOL_FIX_DIR="+dir,
	)
	out, probeErr := probe.CombinedOutput()
	if probeErr == nil {
		t.Fatalf("contender process opened the locked directory successfully:\n%s", out)
	}
	if !strings.Contains(string(out), ErrLocked.Error()) {
		t.Fatalf("contender process output does not mention lock ownership:\n%s", out)
	}

	waitDone := make(chan error, 1)
	go func() { waitDone <- holder.Wait() }()
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("holder helper exited with error: %v; stderr=%s", err, holderStderr.String())
		}
	case <-time.After(20 * time.Second):
		_ = holder.Process.Kill()
		t.Fatalf("holder helper did not exit after its hold; stderr=%s", holderStderr.String())
	}

	// The previous writer has exited; the new writer takes over the tail.
	l, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatalf("Open after holder exit: %v", err)
	}
	assertSeq(t, readAllOrdered(t, l), expectedSeq("H", 40))

	for i := 41; i <= 80; i++ {
		if err := l.Write([]byte(fmt.Sprintf("H:%06d", i))); err != nil {
			t.Fatalf("continuation write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("continuation Close: %v", err)
	}

	l2, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("final reopen: %v", err)
	}
	defer l2.Close()
	assertSeq(t, readAllOrdered(t, l2), expectedSeq("H", 80))
}

// TestWriteOwnershipHelperProcess is the re-exec target used by
// TestWriteOwnership_MultiProcessContention. It is a no-op during normal
// test runs (the AOL_FIX_HELPER environment variable is unset).
func TestWriteOwnershipHelperProcess(t *testing.T) {
	mode := os.Getenv("AOL_FIX_HELPER")
	if mode == "" {
		return
	}

	dir := os.Getenv("AOL_FIX_DIR")
	var opts *Options
	if seg, err := strconv.Atoi(os.Getenv("AOL_FIX_SEG")); err == nil && seg > 0 {
		opts = &Options{SegmentSize: seg}
	}

	l, err := Open(dir, opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper Open failed: %v\n", err)
		os.Exit(2)
	}

	if mode == "probe" {
		fmt.Println("AOL_FIX_PROBE_OPEN_OK")
		_ = l.Close()
		os.Exit(0)
	}

	n, _ := strconv.Atoi(os.Getenv("AOL_FIX_N"))
	for i := 1; i <= n; i++ {
		if err := l.Write([]byte(fmt.Sprintf("H:%06d", i))); err != nil {
			fmt.Fprintf(os.Stderr, "helper write %d failed: %v\n", i, err)
			os.Exit(4)
		}
	}
	fmt.Println("AOL_FIX_HELPER_READY")

	if hold := os.Getenv("AOL_FIX_HOLD"); hold != "" {
		if d, err := time.ParseDuration(hold); err == nil {
			time.Sleep(d)
		}
	}
	if err := l.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "helper Close failed: %v\n", err)
		os.Exit(5)
	}
	os.Exit(0)
}

// TestWriteOwnership_RotationOrder writes a large ordered stream through
// batches and single writes with a tiny segment size, closes, reopens and
// appends again. Every acknowledged record must be present in global order
// regardless of how many segments were rotated.
func TestWriteOwnership_RotationOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")

	l, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatal(err)
	}

	const first = 600
	var batch Batch
	for i := 1; i <= first; i++ {
		batch.Write([]byte(fmt.Sprintf("R:%06d", i)))
		if i%25 == 0 {
			if err := l.WriteBatch(&batch); err != nil {
				t.Fatalf("batch ending at %d: %v", i, err)
			}
		}
	}
	if len(batch.datas) > 0 {
		if err := l.WriteBatch(&batch); err != nil {
			t.Fatalf("final batch: %v", err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatalf("reopen rotated log: %v", err)
	}
	assertSeq(t, readAllOrdered(t, l2), expectedSeq("R", first))

	const total = 1200
	for i := first + 1; i <= total; i++ {
		if err := l2.Write([]byte(fmt.Sprintf("R:%06d", i))); err != nil {
			t.Fatalf("post-reopen write %d: %v", i, err)
		}
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}

	l3, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("final reopen: %v", err)
	}
	defer l3.Close()
	assertSeq(t, readAllOrdered(t, l3), expectedSeq("R", total))
}

// findSegmentFile returns the path of the 20-digit segment file in dir.
func findSegmentFile(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() && len(e.Name()) == 20 {
			return filepath.Join(dir, e.Name())
		}
	}
	t.Fatalf("no segment file found in %s", dir)
	return ""
}

// TestWriteOwnership_TornTailRecovery simulates a writer killed mid-append:
// the tail segment ends with a length-prefixed frame whose payload is cut
// short. Open must trim only that un-acknowledged fragment, expose every
// complete record in order, and let a new writer append without a file hole.
func TestWriteOwnership_TornTailRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")

	l, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []string{"complete-1", "complete-2"} {
		if err := l.Write([]byte(rec)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	segPath := findSegmentFile(t, dir)
	// Append a partial frame: declared payload size 100, only 3 bytes present.
	g, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	var hdr [binary.MaxVarintLen64]byte
	hn := binary.PutUvarint(hdr[:], 100)
	if _, err := g.Write(hdr[:hn]); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(dir, &Options{SegmentSize: 64})
	if err != nil {
		t.Fatalf("Open should recover the torn tail: %v", err)
	}
	assertSeq(t, readAllOrdered(t, l2), []string{"complete-1", "complete-2"})

	if err := l2.Write([]byte("complete-3")); err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}

	l3, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("reopen after recovered append: %v", err)
	}
	defer l3.Close()
	assertSeq(t, readAllOrdered(t, l3), []string{
		"complete-1", "complete-2", "complete-3",
	})

	// The recovered segment must be a clean frame stream with no trailing
	// fragment and no sparse hole: re-parsing every frame must consume the
	// whole file.
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	if completeEntryPrefixLen(raw) != len(raw) {
		t.Fatalf("segment still contains a partial frame or hole (len=%d valid=%d)",
			len(raw), completeEntryPrefixLen(raw))
	}
}

// TestWriteOwnership_GenuineCorruptionStillRejected ensures recovery only
// trims a trailing partial frame: a tail whose leading bytes are not a valid
// frame still makes Open fail with ErrCorrupt.
func TestWriteOwnership_GenuineCorruptionStillRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(segPath, []byte{0xff, 0xff, 0xff}, 0o640); err != nil {
		t.Fatal(err)
	}

	_, err := Open(dir, nil)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open with corrupt leading bytes: error = %v, want ErrCorrupt", err)
	}

	// The failed attempt must have released the lock: a fresh Open on a
	// repaired directory (corrupt segment removed) succeeds.
	if err := os.Remove(segPath); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("Open after failed attempt and repair: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}
