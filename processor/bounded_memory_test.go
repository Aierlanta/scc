// SPDX-License-Identifier: MIT

package processor

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func resetBoundedMemoryFlags(t *testing.T) {
	t.Helper()
	BoundedMemory = false
	BoundedMemoryDir = ""
	BoundedMemoryMaxInMemoryFiles = 0
	BoundedMemoryStats = false
	boundedMemoryDirAbs = ""
	FormatMulti = ""
	SortBy = "files"
	Files = false
	Cognitive = false
}

func TestBoundedMemoryStoreSpillsWhenOverCap(t *testing.T) {
	resetBoundedMemoryFlags(t)
	dir := t.TempDir()
	store := newBoundedMemoryStore(dir, 1)

	for i := 0; i < 3; i++ {
		if err := store.add(&FileJob{
			Language: "Go",
			Filename: "f.go",
			Location: filepath.Join("src", "f.go"),
			Lines:    int64(i + 1),
			Code:     int64(i + 1),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.finish(); err != nil {
		t.Fatal(err)
	}

	if store.spills == 0 {
		t.Fatalf("expected spills > 0 with max=1 and 3 files, got %d", store.spills)
	}
	if store.peakInMemory != 1 {
		t.Fatalf("peak_in_memory_files=%d want 1", store.peakInMemory)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	nonEmpty := 0
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().IsRegular() && info.Size() > 0 {
			nonEmpty++
		}
	}
	if nonEmpty == 0 {
		t.Fatal("expected at least one non-empty spill file left in spill dir")
	}

	var got []int64
	for job := range store.replay() {
		got = append(got, job.Lines)
	}
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("replay order/content = %v", got)
	}
}

func TestFileSummarizeMultiBoundedMatchesUnboundedJSONCSV(t *testing.T) {
	resetBoundedMemoryFlags(t)
	defer resetBoundedMemoryFlags(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 8)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 100, Uloc: 8}
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 20, Code: 15, Comment: 2, Blank: 3, Complexity: 4, Bytes: 200, Uloc: 15}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 50, Uloc: 4}
		close(ch)
		return ch
	}

	FormatMulti = "json:stdout,csv:stdout,json2:stdout"
	unbounded := fileSummarizeMulti(makeInput())

	spill := t.TempDir()
	BoundedMemory = true
	BoundedMemoryDir = spill
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMultiBounded(makeInput())

	if unbounded != bounded {
		t.Fatalf("bounded output differed from unbounded\n--- unbounded ---\n%s\n--- bounded ---\n%s", unbounded, bounded)
	}
}

func TestFileSummarizeMultiBoundedTabularTotalsMatch(t *testing.T) {
	resetBoundedMemoryFlags(t)
	defer resetBoundedMemoryFlags(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 8)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 100}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 50}
		close(ch)
		return ch
	}

	FormatMulti = "tabular:stdout,wide:stdout"
	unbounded := fileSummarizeMulti(makeInput())

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMultiBounded(makeInput())

	if extractTabularTotalLine(unbounded) == "" || extractTabularTotalLine(unbounded) != extractTabularTotalLine(bounded) {
		t.Fatalf("tabular totals mismatch\nunbounded total: %q\nbounded total: %q\n--- unbounded ---\n%s\n--- bounded ---\n%s",
			extractTabularTotalLine(unbounded), extractTabularTotalLine(bounded), unbounded, bounded)
	}
}

func extractTabularTotalLine(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "Total") {
			return strings.Join(strings.Fields(line), " ")
		}
	}
	return ""
}

func TestCSVStreamBoundedHonorsFileDestinationAndSort(t *testing.T) {
	resetBoundedMemoryFlags(t)
	defer resetBoundedMemoryFlags(t)

	makeInput := func() chan *FileJob {
		ch := make(chan *FileJob, 8)
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 2, Code: 2, Bytes: 20, Uloc: 2}
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 10, Bytes: 100, Uloc: 10}
		close(ch)
		return ch
	}

	// Unbounded reference (stdout capture via buffer writer path).
	var unboundedBuf bytes.Buffer
	_ = toCSVStreamWriter(makeInput(), &unboundedBuf, false)

	outFile := filepath.Join(t.TempDir(), "out.csv")
	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	FormatMulti = "csv-stream:" + outFile

	_ = fileSummarizeMultiBounded(makeInput())

	got, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != unboundedBuf.String() {
		t.Fatalf("csv-stream file destination mismatch\nwant:\n%s\ngot:\n%s", unboundedBuf.String(), got)
	}

	// With an explicit file-row sort key, rows must follow sorted order.
	SortBy = "name"
	BoundedMemoryDir = t.TempDir()
	outSorted := filepath.Join(t.TempDir(), "sorted.csv")
	FormatMulti = "csv-stream:" + outSorted
	_ = fileSummarizeMultiBounded(makeInput())
	sortedBytes, err := os.ReadFile(outSorted)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(sortedBytes)), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected header + 2 rows, got %q", sortedBytes)
	}
	// name sort compares filename column; a.go before b.go
	if !strings.Contains(lines[1], "a.go") || !strings.Contains(lines[2], "b.go") {
		t.Fatalf("expected sorted by name, got:\n%s", sortedBytes)
	}
}

func TestBoundedMemoryStatsLine(t *testing.T) {
	resetBoundedMemoryFlags(t)
	defer resetBoundedMemoryFlags(t)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = old }()

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = true
	FormatMulti = "json:stdout"

	ch := make(chan *FileJob, 4)
	ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 1, Code: 1, Bytes: 1}
	ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 1, Code: 1, Bytes: 1}
	close(ch)
	_ = fileSummarizeMultiBounded(ch)

	_ = w.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)
	stderr := buf.String()
	lines := strings.Split(strings.TrimSpace(stderr), "\n")
	var statsLine string
	for _, line := range lines {
		if strings.HasPrefix(line, "bounded-memory:") {
			if statsLine != "" {
				t.Fatalf("expected exactly one stats line, got extra: %q", stderr)
			}
			statsLine = line
		}
	}
	if statsLine == "" {
		t.Fatalf("missing bounded-memory stats line in %q", stderr)
	}
	if !strings.Contains(statsLine, "spills=") || !strings.Contains(statsLine, "peak_in_memory_files=") {
		t.Fatalf("stats line missing fields: %q", statsLine)
	}
	if !strings.Contains(statsLine, "spills=0") && !strings.Contains(statsLine, "spills=") {
		t.Fatalf("bad spills field: %q", statsLine)
	}
	// max=1 with 2 files must spill
	if strings.Contains(statsLine, "spills=0") {
		t.Fatalf("expected spills>0, got %q", statsLine)
	}
}

func TestSetupBoundedMemoryCreatesDirAndValidates(t *testing.T) {
	resetBoundedMemoryFlags(t)
	defer resetBoundedMemoryFlags(t)

	BoundedMemory = true
	if err := setupBoundedMemory(); err == nil {
		t.Fatal("expected error when dir missing")
	}

	BoundedMemoryDir = filepath.Join(t.TempDir(), "nested", "spill")
	BoundedMemoryMaxInMemoryFiles = 0
	if err := setupBoundedMemory(); err == nil {
		t.Fatal("expected error when max <= 0")
	}

	BoundedMemoryMaxInMemoryFiles = 2
	if err := setupBoundedMemory(); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(BoundedMemoryDir); err != nil || !st.IsDir() {
		t.Fatalf("spill dir not created: %v", err)
	}
	if boundedMemoryDirAbs == "" {
		t.Fatal("expected abs spill path")
	}
}
