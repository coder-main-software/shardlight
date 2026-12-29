package index

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func doc(id, body string) Document {
	return Document{ID: id, Fields: map[string]any{"body": body}}
}

// crash simulates a process crash: release file handles without flushing.
func crash(s *Shard) {
	close(s.done)
	s.wg.Wait()
	s.log.f.Close()
	s.lock.Close()
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCrashRecoveryWithTornWAL(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, DefaultSchema(), Options{SyncWrites: true})
	must(t, err)
	must(t, s.Add(doc("a", "committed"), doc("b", "committed")))
	must(t, s.Flush())
	must(t, s.Add(doc("c", "only in wal")))
	must(t, s.Delete("a"))
	crash(s)

	f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_APPEND|os.O_WRONLY, 0)
	must(t, err)
	f.Write([]byte{9, 0, 0, 0, 1, 2}) // a half-written record
	f.Close()

	s, err = Open(dir, DefaultSchema(), Options{})
	must(t, err)
	defer s.Close()
	for id, want := range map[string]bool{"a": false, "b": true, "c": true} {
		if _, ok, err := s.Get(id); err != nil || ok != want {
			t.Errorf("Get(%s)=%v,%v want %v", id, ok, err, want)
		}
	}
}

func TestPostingsSkipAndMerge(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultSchema(), Options{MergeFactor: 100})
	must(t, err)
	defer s.Close()
	const n = 1000
	for i := range n {
		body := "common"
		if i%7 == 0 {
			body += " seven seven"
		}
		must(t, s.Add(doc(fmt.Sprint(i), body)))
		if i%300 == 299 {
			must(t, s.Flush())
		}
	}
	for i := 0; i < n; i += 2 {
		must(t, s.Delete(fmt.Sprint(i)))
	}
	must(t, s.Flush())
	must(t, s.ForceMerge())
	segs, release := s.Acquire()
	defer release()
	if len(segs) != 1 || segs[0].NumDocs() != n/2 || segs[0].Deleted.Count() != 0 {
		t.Fatalf("unexpected merge result: %+v", s.Stats())
	}
	p := segs[0].Postings("body", "common")
	for _, target := range []uint32{0, 1, 127, 128, 129, 400, 499} {
		if got := p.Advance(target); got != target {
			t.Fatalf("Advance(%d)=%d", target, got)
		}
	}
	if p.Advance(500) != NoMore || p.Next() != NoMore {
		t.Fatal("iterator should be exhausted")
	}
	q := segs[0].Postings("body", "seven")
	for ; q.Doc() != NoMore; q.Next() {
		if pos := q.Positions(nil); len(pos) != 2 || pos[0] != 1 || pos[1] != 2 {
			t.Fatalf("wrong positions after merge: %v", pos)
		}
	}
}

func TestCorruptSegmentDetected(t *testing.T) {
	data, err := encodeSegment(buildData(DefaultSchema(), map[string]*analyzedDoc{}))
	must(t, err)
	data[len(data)/2] ^= 0xff
	if _, err := parseSegment("x", data, true); err == nil {
		t.Fatal("corruption not detected")
	}
}

func TestTermDictionarySeekAndLookup(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultSchema(), Options{})
	must(t, err)
	defer s.Close()
	var body string
	for i := range 500 { // spans many front-coded blocks
		body += fmt.Sprintf("k%04d ", i*2)
	}
	must(t, s.Add(doc("a", body)))
	must(t, s.Flush())
	segs, release := s.Acquire()
	defer release()
	for i := range 1001 {
		term := fmt.Sprintf("k%04d", i)
		_, found := segs[0].Lookup("body", term)
		if found != (i%2 == 0 && i < 1000) {
			t.Fatalf("Lookup(%s)=%v", term, found)
		}
		next, ok := segs[0].Terms("body", term).Next()
		if want := fmt.Sprintf("k%04d", i+i%2); i <= 998 && (!ok || next.Term != want) {
			t.Fatalf("seek(%s)=%q want %q", term, next.Term, want)
		}
	}
}

func TestSnapshotSurvivesMergeAndClose(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultSchema(), Options{})
	must(t, err)
	must(t, s.Add(doc("a", "alpha")))
	must(t, s.Flush())
	must(t, s.Add(doc("b", "beta")))
	must(t, s.Flush())
	old, release := s.Acquire()
	must(t, s.ForceMerge())
	must(t, s.Close())
	// The mappings must still be readable: a premature munmap would crash here.
	if old[0].ID(0) != "a" || old[1].Postings("body", "beta") == nil {
		t.Fatal("old snapshot is unreadable")
	}
	release()
	release() // idempotent
}
