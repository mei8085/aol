package aol

import (
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"
)

func TestReadWrite(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	defer os.RemoveAll("tmp/")

	for i := 1; i <= 10; i++ {
		key := fmt.Sprintf("key_%d", i)
		err = l.Write([]byte(key))
		if err != nil {
			t.Fatalf("expected %v, got %v", nil, err)
		}
	}

	segs := l.Segments()
	for i := 1; i <= segs; i++ {
		for j := 0; j < 10; j++ {
			key := fmt.Sprintf("key_%d", j+1)
			data, err := l.Read(uint64(i), uint64(j))
			if err != nil {
				t.Fatalf("expected %v, got %v", nil, err)
			}
			if string(data) != key {
				t.Fatalf("expected %s, got %s", key, data)
			}
		}
	}

	// Read -- random access
	for _, i := range rand.Perm(10) {
		index := uint64(i)
		key := fmt.Sprintf("key_%d", index+1)
		data, err := l.Read(1, index)
		if err != nil {
			if err == ErrEOF {
				continue
			}
			t.Fatal(err)
		}
		if key != string(data) {
			t.Fatalf("expected %v, got %v", key, string(data))
		}
	}
}

func TestReadWrite_Close(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 10; i++ {
		// Write - append next item
		key := fmt.Sprintf("key_%d", i)
		err = l.Write([]byte(key))
		if err != nil {
			t.Fatalf("expected %v, got %v", nil, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen file and read data
	p, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	defer os.RemoveAll("tmp/")

	segs := l.Segments()
	for i := 1; i <= segs; i++ {
		for j := 0; j < 10; j++ {
			key := fmt.Sprintf("key_%d", j+1)
			data, err := p.Read(uint64(i), uint64(j))
			if err != nil {
				t.Fatalf("expected %v, got %v", nil, err)
			}
			if string(data) != key {
				t.Fatalf("expected %s, got %s", key, data)
			}
		}
	}
}

func TestWriteBatch_EmptyPayloads(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll("tmp/")

	// A batch with records that all have empty payloads.
	b := new(Batch)
	b.Write(nil)
	b.Write([]byte{})
	b.Write([]byte("three"))
	b.Write(nil)
	if err := l.WriteBatch(b); err != nil {
		t.Fatal(err)
	}

	want := []string{"", "", "three", ""}
	for i, w := range want {
		data, err := l.Read(1, uint64(i))
		if err != nil {
			t.Fatalf("read %d: expected %v, got %v", i, nil, err)
		}
		if string(data) != w {
			t.Fatalf("read %d: expected %q, got %q", i, w, data)
		}
	}
	if _, err := l.Read(1, uint64(len(want))); err != ErrEOF {
		t.Fatalf("expected %v, got %v", ErrEOF, err)
	}

	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: the entries, including empty ones, must still line up.
	p, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i, w := range want {
		data, err := p.Read(1, uint64(i))
		if err != nil {
			t.Fatalf("reopen read %d: expected %v, got %v", i, nil, err)
		}
		if string(data) != w {
			t.Fatalf("reopen read %d: expected %q, got %q", i, w, data)
		}
	}
	if _, err := p.Read(1, uint64(len(want))); err != ErrEOF {
		t.Fatalf("expected %v, got %v", ErrEOF, err)
	}
}

func TestWriteBatch_EmptyBatchIsNoop(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	defer os.RemoveAll("tmp/")

	if err := l.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	segs := l.Segments()
	before, err := os.Stat(logPath + "/" + segmentName(1))
	if err != nil {
		t.Fatal(err)
	}

	// An empty batch must not create log positions or touch the segment files.
	b := new(Batch)
	if err := l.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if l.Segments() != segs {
		t.Fatalf("expected %d segments, got %d", segs, l.Segments())
	}
	after, err := os.Stat(logPath + "/" + segmentName(1))
	if err != nil {
		t.Fatal(err)
	}
	if before.Size() != after.Size() {
		t.Fatalf("expected segment size %d, got %d", before.Size(), after.Size())
	}
	if _, err := l.Read(1, 1); err != ErrEOF {
		t.Fatalf("expected %v, got %v", ErrEOF, err)
	}
	if data, err := l.Read(1, 0); err != nil || string(data) != "first" {
		t.Fatalf("expected %q, got %q (%v)", "first", data, err)
	}
}

func TestWriteBatch_EmptyPayloadsAfterReopen(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	defer os.RemoveAll("tmp/")

	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	b := new(Batch)
	b.Write(nil)
	b.Write(nil)
	if err := l.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := l.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	p, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	want := []string{"first", "", "", "last"}
	for i, w := range want {
		data, err := p.Read(1, uint64(i))
		if err != nil {
			t.Fatalf("read %d: expected %v, got %v", i, nil, err)
		}
		if string(data) != w {
			t.Fatalf("read %d: expected %q, got %q", i, w, data)
		}
	}
	if _, err := p.Read(1, uint64(len(want))); err != ErrEOF {
		t.Fatalf("expected %v, got %v", ErrEOF, err)
	}
}

func TestWriteBatch_EmptyPayloadsAcrossSegments(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	opts := &Options{SegmentSize: 8}
	l, err := Open(logPath, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll("tmp/")

	var want []string
	for i := 0; i < 20; i++ {
		b := new(Batch)
		b.Write(nil)
		b.Write([]byte("x"))
		if err := l.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		want = append(want, "", "x")
	}
	if l.Segments() < 2 {
		t.Fatalf("expected multiple segments, got %d", l.Segments())
	}

	segs := l.Segments()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify every position across every segment.
	p, err := Open(logPath, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var got []string
	for s := uint64(1); s <= uint64(segs); s++ {
		for i := uint64(0); ; i++ {
			data, err := p.Read(s, i)
			if err == ErrEOF {
				break
			}
			if err != nil {
				t.Fatalf("read seg %d pos %d: %v", s, i, err)
			}
			got = append(got, string(data))
		}
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d entries, got %d", len(want), len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("entry %d: expected %q, got %q", i, want[i], got[i])
		}
	}
}

func TestCycle_AOL(t *testing.T) {
	logPath := "tmp/" + strings.Join(strings.Split(t.Name(), "/")[1:], "/")
	l, err := Open(logPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	defer os.RemoveAll("tmp/")
	for i := 1; i <= 100; i++ {
		key := fmt.Sprintf("key_%d", i)
		l.Write([]byte(key))
	}
	l.cycle()
	for i := 101; i <= 200; i++ {
		key := fmt.Sprintf("key_%d", i)
		l.Write([]byte(key))
	}

	segs := l.Segments()
	var lastKey string
	for i := 1; i <= segs; i++ {
		j := 0
		for {
			data, err := l.Read(uint64(i), uint64(j))
			// fmt.Println("---->", i, l.Segments(), string(data), err)
			if err != nil {
				if err == ErrEOF {
					break
				}
				t.Fatalf("expected %v, got %v", nil, err)
			}
			lastKey = string(data)
			j++
		}
	}

	if lastKey != "key_200" {
		t.Fatalf("expected %v, got %v", "key_200", lastKey)

	}
}
