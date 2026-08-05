// SPDX-License-Identifier: MIT

package processor

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func resetBoundedMemoryGlobals(t *testing.T) {
	t.Helper()
	prev := struct {
		bm, stats, files, cog, more, pct, ci, hb bool
		dir, fm, sort, format                    string
		max                                      int
	}{
		bm: BoundedMemory, stats: BoundedMemoryStats, files: Files, cog: Cognitive,
		more: More, pct: Percent, ci: Ci, hb: HBorder,
		dir: BoundedMemoryDir, fm: FormatMulti, sort: SortBy, format: Format,
		max: BoundedMemoryMaxInMemoryFiles,
	}
	t.Cleanup(func() {
		BoundedMemory = prev.bm
		BoundedMemoryStats = prev.stats
		Files = prev.files
		Cognitive = prev.cog
		More = prev.more
		Percent = prev.pct
		Ci = prev.ci
		HBorder = prev.hb
		BoundedMemoryDir = prev.dir
		FormatMulti = prev.fm
		SortBy = prev.sort
		Format = prev.format
		BoundedMemoryMaxInMemoryFiles = prev.max
	})

	BoundedMemory = false
	BoundedMemoryDir = ""
	BoundedMemoryMaxInMemoryFiles = 0
	BoundedMemoryStats = false
	FormatMulti = ""
	SortBy = "files"
	Files = false
	Cognitive = false
	More = false
	Format = ""
	Percent = false
	Ci = false
	HBorder = false
	ulocLanguageCount = map[string]map[string]struct{}{}
	ulocGlobalCount = map[string]struct{}{}
}

func TestBoundedFileStoreSpillsWhenOverMax(t *testing.T) {
	resetBoundedMemoryGlobals(t)
	dir := t.TempDir()
	store, err := newBoundedFileStore(dir, 1)
	if err != nil {
		t.Fatal(err)
	}

	jobs := []*FileJob{
		{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 1, Code: 1},
		{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 2, Code: 2},
		{Language: "Go", Filename: "c.go", Location: "c.go", Lines: 3, Code: 3},
	}
	for _, j := range jobs {
		if err := store.add(j); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.closeWriters(); err != nil {
		t.Fatal(err)
	}

	if store.spills == 0 {
		t.Fatalf("expected spills > 0 with max=1 and 3 files, got %d", store.spills)
	}
	if store.peakInMemory != 1 {
		t.Fatalf("peak_in_memory_files=%d, want 1", store.peakInMemory)
	}

	info, err := os.Stat(store.spillPath)
	if err != nil {
		t.Fatalf("expected spill file to exist: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected non-empty spill file")
	}
	// Spill file must still exist after close (not deleted).
	if _, err := os.Stat(store.spillPath); err != nil {
		t.Fatalf("spill file deleted before process exit: %v", err)
	}

	all, err := store.collectAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("collectAll len=%d, want 3", len(all))
	}
	for i, want := range []string{"a.go", "b.go", "c.go"} {
		if all[i].Filename != want {
			t.Fatalf("order[%d]=%s, want %s", i, all[i].Filename, want)
		}
	}
}

func TestBoundedFileStoreNoSpillWhenUnderMax(t *testing.T) {
	resetBoundedMemoryGlobals(t)
	dir := t.TempDir()
	store, err := newBoundedFileStore(dir, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.add(&FileJob{Language: "Go", Filename: "a.go", Location: "a.go"}); err != nil {
		t.Fatal(err)
	}
	if err := store.closeWriters(); err != nil {
		t.Fatal(err)
	}
	if store.spills != 0 {
		t.Fatalf("spills=%d, want 0", store.spills)
	}
	if _, err := os.Stat(store.spillPath); !os.IsNotExist(err) {
		t.Fatalf("spill file should not exist when nothing spilled, err=%v", err)
	}
}

func TestValidateBoundedMemoryFlags(t *testing.T) {
	resetBoundedMemoryGlobals(t)
	if err := validateBoundedMemoryFlags(); err != nil {
		t.Fatalf("disabled mode should not validate: %v", err)
	}

	BoundedMemory = true
	if err := validateBoundedMemoryFlags(); err == nil {
		t.Fatal("expected error when dir missing")
	}
	BoundedMemoryDir = t.TempDir()
	if err := validateBoundedMemoryFlags(); err == nil {
		t.Fatal("expected error when max <= 0")
	}
	BoundedMemoryMaxInMemoryFiles = 1
	if err := validateBoundedMemoryFlags(); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareBoundedMemoryDirExcludesFromPathDenyList(t *testing.T) {
	resetBoundedMemoryGlobals(t)
	BoundedMemory = true
	spill := filepath.Join(t.TempDir(), "scc-spill-xyz")
	BoundedMemoryDir = spill
	BoundedMemoryMaxInMemoryFiles = 1
	PathDenyList = []string{".git"}

	if err := prepareBoundedMemoryDir(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(spill); err != nil {
		t.Fatalf("dir should be created: %v", err)
	}
	found := false
	for _, d := range PathDenyList {
		if d == "scc-spill-xyz" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected spill dir basename in PathDenyList, got %v", PathDenyList)
	}
}

func TestFileSummarizeMultiBoundedMatchesUnboundedJSONCSV(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 4)
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 100, Uloc: 8}
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 50, Uloc: 4}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 20, Code: 15, Comment: 2, Blank: 3, Complexity: 3, Bytes: 200, Uloc: 15}
		close(ch)
		return ch
	}

	dir := t.TempDir()
	FormatMulti = "json:stdout,csv:stdout,json2:stdout"
	SortBy = "files"

	unbounded := fileSummarizeMultiUnbounded(makeInput())

	BoundedMemory = true
	BoundedMemoryDir = filepath.Join(dir, "spill")
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = false
	bounded := fileSummarizeMultiBounded(makeInput())

	if unbounded != bounded {
		t.Fatalf("bounded output differs from unbounded\n--- unbounded ---\n%s\n--- bounded ---\n%s", unbounded, bounded)
	}

	// Spill file should remain and be non-empty.
	entries, err := os.ReadDir(BoundedMemoryDir)
	if err != nil {
		t.Fatal(err)
	}
	nonEmpty := false
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > 0 {
			nonEmpty = true
		}
	}
	if !nonEmpty {
		t.Fatal("expected at least one non-empty spill file")
	}
}

func TestFileSummarizeMultiBoundedCSVStreamDestAndSort(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 10, Code: 8, Comment: 0, Blank: 2, Complexity: 1, Bytes: 10, Uloc: 8}
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 5, Uloc: 4}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 3, Code: 2, Comment: 0, Blank: 1, Complexity: 0, Bytes: 3, Uloc: 2}
		close(ch)
		return ch
	}

	dir := t.TempDir()
	unboundedOut := filepath.Join(dir, "unbounded.csv")
	boundedOut := filepath.Join(dir, "bounded.csv")
	spill := filepath.Join(dir, "spill")

	// Capture unbounded csv-stream stdout by writing through the same sort path
	// into a buffer via format-multi file destination is ignored unboundedly —
	// so compare using sorted collect + writeCSVStream for the reference, and
	// bounded file destination for the mode under test.
	SortBy = "name"
	FormatMulti = "csv-stream:stdout"

	refJobs := []*FileJob{
		{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 10, Code: 8, Comment: 0, Blank: 2, Complexity: 1, Bytes: 10, Uloc: 8},
		{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 5, Uloc: 4},
		{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 3, Code: 2, Comment: 0, Blank: 1, Complexity: 0, Bytes: 3, Uloc: 2},
	}
	sortFileJobsForCSVStream(refJobs)
	refFile, err := os.Create(unboundedOut)
	if err != nil {
		t.Fatal(err)
	}
	writeCSVStream(refFile, jobsToChan(refJobs))
	refFile.Close()

	BoundedMemory = true
	BoundedMemoryDir = spill
	BoundedMemoryMaxInMemoryFiles = 1
	FormatMulti = "csv-stream:" + boundedOut
	_ = fileSummarizeMultiBounded(makeInput())

	want, err := os.ReadFile(unboundedOut)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(boundedOut)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(got) {
		t.Fatalf("csv-stream dest mismatch\nwant:\n%s\ngot:\n%s", want, got)
	}

	// Sorted by filename: a.go, b.go, c.py
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")
	if len(lines) < 4 {
		t.Fatalf("expected header + 3 rows, got %d lines", len(lines))
	}
	if !strings.Contains(lines[1], "a.go") {
		t.Fatalf("expected a.go first after sort, row=%q", lines[1])
	}
	if !strings.Contains(lines[2], "b.go") {
		t.Fatalf("expected b.go second, row=%q", lines[2])
	}
	if !strings.Contains(lines[3], "c.py") {
		t.Fatalf("expected c.py third, row=%q", lines[3])
	}
}

func TestFileSummarizeMultiBoundedTabularTotals(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 2)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 100}
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 20, Code: 16, Comment: 2, Blank: 2, Complexity: 4, Bytes: 200}
		close(ch)
		return ch
	}

	FormatMulti = "tabular:stdout,wide:stdout"
	SortBy = "files"
	unbounded := fileSummarizeMultiUnbounded(makeInput())

	BoundedMemory = true
	BoundedMemoryDir = filepath.Join(t.TempDir(), "spill")
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMultiBounded(makeInput())

	extractTotal := func(out string) string {
		for line := range strings.SplitSeq(out, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "Total") {
				return strings.Join(strings.Fields(line), " ")
			}
		}
		return ""
	}

	// Compare all Total lines (tabular + wide).
	uTotals := []string{}
	bTotals := []string{}
	for line := range strings.SplitSeq(unbounded, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Total") {
			uTotals = append(uTotals, strings.Join(strings.Fields(line), " "))
		}
	}
	for line := range strings.SplitSeq(bounded, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Total") {
			bTotals = append(bTotals, strings.Join(strings.Fields(line), " "))
		}
	}
	if len(uTotals) == 0 {
		t.Fatalf("no Total line in unbounded:\n%s", unbounded)
	}
	if fmt.Sprint(uTotals) != fmt.Sprint(bTotals) {
		t.Fatalf("totals mismatch unbounded=%v bounded=%v\nfirst unbounded total=%q", uTotals, bTotals, extractTotal(unbounded))
	}
}

func TestBoundedMemoryStatsLine(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w

	BoundedMemory = true
	BoundedMemoryDir = filepath.Join(t.TempDir(), "spill")
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = true
	FormatMulti = "json:stdout"
	SortBy = "files"

	ch := make(chan *FileJob, 3)
	ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 1, Code: 1}
	ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 1, Code: 1}
	ch <- &FileJob{Language: "Go", Filename: "c.go", Location: "c.go", Lines: 1, Code: 1}
	close(ch)
	_ = fileSummarizeMultiBounded(ch)

	w.Close()
	os.Stderr = old

	buf := make([]byte, 4096)
	n, _ := r.Read(buf)
	r.Close()
	stderr := string(buf[:n])

	lines := 0
	var statsLine string
	for line := range strings.SplitSeq(stderr, "\n") {
		if strings.HasPrefix(line, "bounded-memory:") {
			lines++
			statsLine = line
		}
	}
	if lines != 1 {
		t.Fatalf("expected exactly 1 bounded-memory stats line, got %d in %q", lines, stderr)
	}
	if !strings.Contains(statsLine, "spills=") || !strings.Contains(statsLine, "peak_in_memory_files=") {
		t.Fatalf("stats line missing fields: %q", statsLine)
	}
	var spills, peak int
	if _, err := fmt.Sscanf(statsLine, "bounded-memory: spills=%d peak_in_memory_files=%d", &spills, &peak); err != nil {
		t.Fatalf("parse stats %q: %v", statsLine, err)
	}
	if spills <= 0 {
		t.Fatalf("spills=%d, want > 0", spills)
	}
	if peak != 1 {
		t.Fatalf("peak=%d, want 1", peak)
	}
}

func TestSpillRecordRoundTrip(t *testing.T) {
	job := &FileJob{
		Language: "Go", Filename: "x.go", Extension: "go", Location: "x.go",
		Bytes: 9, Lines: 3, Code: 2, Comment: 0, Blank: 1, Complexity: 1, Cognitive: 2, Uloc: 2,
		WeightedComplexity: 1.5, Binary: false, Minified: true, Generated: false,
	}
	b, err := json.Marshal(fileJobToSpill(job))
	if err != nil {
		t.Fatal(err)
	}
	var rec spillRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		t.Fatal(err)
	}
	got := spillToFileJob(rec)
	if got.Language != job.Language || got.Filename != job.Filename || got.Code != job.Code || got.Cognitive != job.Cognitive || !got.Minified {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
}
