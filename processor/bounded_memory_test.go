// SPDX-License-Identifier: MIT

package processor

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func resetBoundedMemoryFlags(t *testing.T) {
	t.Helper()
	prev := struct {
		enabled bool
		dir     string
		max     int
		stats   bool
		multi   string
		sortBy  string
		files   bool
	}{
		BoundedMemory,
		BoundedMemoryDir,
		BoundedMemoryMaxInMemoryFiles,
		BoundedMemoryStats,
		FormatMulti,
		SortBy,
		Files,
	}
	t.Cleanup(func() {
		BoundedMemory = prev.enabled
		BoundedMemoryDir = prev.dir
		BoundedMemoryMaxInMemoryFiles = prev.max
		BoundedMemoryStats = prev.stats
		FormatMulti = prev.multi
		SortBy = prev.sortBy
		Files = prev.files
	})
}

func sampleJobs() []*FileJob {
	return []*FileJob{
		{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 20, Code: 15, Comment: 2, Blank: 3, Complexity: 4, Bytes: 100, Uloc: 10},
		{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 50, Uloc: 7},
		{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 30, Code: 25, Comment: 3, Blank: 2, Complexity: 5, Bytes: 200, Uloc: 20},
	}
}

func jobsToChan(jobs []*FileJob) chan *FileJob {
	ch := make(chan *FileJob, len(jobs))
	for _, j := range jobs {
		// Copy so spill nil-ing Content etc. cannot surprise callers.
		cp := *j
		ch <- &cp
	}
	close(ch)
	return ch
}

func TestBoundedFileStoreSpillsWhenOverMax(t *testing.T) {
	dir := t.TempDir()
	store := newBoundedFileStore(dir, 1)
	for _, j := range sampleJobs() {
		cp := *j
		if err := store.Add(&cp); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if store.Spills() == 0 {
		t.Fatalf("expected spills > 0 with max=1 and %d files", len(sampleJobs()))
	}
	if store.Peak() != 1 {
		t.Fatalf("peak_in_memory_files=%d, want 1", store.Peak())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	nonEmpty := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > 0 {
			nonEmpty++
		}
	}
	if nonEmpty == 0 {
		t.Fatal("expected at least one non-empty spill file in spill dir")
	}
}

func TestBoundedMemoryFormatMultiJSONMatchesUnbounded(t *testing.T) {
	resetBoundedMemoryFlags(t)
	SortBy = "name"
	FormatMulti = "json:stdout"

	jobs := sampleJobs()
	unbounded := fileSummarizeMulti(jobsToChan(jobs))

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(jobsToChan(jobs))

	if unbounded != bounded {
		t.Fatalf("bounded json output differs from unbounded\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestBoundedMemoryFormatMultiCSVMatchesUnbounded(t *testing.T) {
	resetBoundedMemoryFlags(t)
	SortBy = "name"
	FormatMulti = "csv:stdout"

	jobs := sampleJobs()
	unbounded := fileSummarizeMulti(jobsToChan(jobs))

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(jobsToChan(jobs))

	if unbounded != bounded {
		t.Fatalf("bounded csv output differs from unbounded\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestBoundedMemoryFormatMultiCSVStreamSortedAndFileDest(t *testing.T) {
	resetBoundedMemoryFlags(t)
	SortBy = "name"
	jobs := sampleJobs()

	// Unbounded csv-stream always writes to stdout.
	FormatMulti = "csv-stream:stdout"
	var unboundedBuf bytes.Buffer
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	_ = fileSummarizeMulti(jobsToChan(jobs))
	_ = w.Close()
	os.Stdout = oldStdout
	_, _ = unboundedBuf.ReadFrom(r)
	_ = r.Close()
	unbounded := unboundedBuf.String()

	// Bounded with file destination must write the same bytes to that file.
	outFile := filepath.Join(t.TempDir(), "out.csv")
	spillDir := t.TempDir()
	BoundedMemory = true
	BoundedMemoryDir = spillDir
	BoundedMemoryMaxInMemoryFiles = 1
	FormatMulti = "csv-stream:" + outFile

	var stdoutBuf bytes.Buffer
	r2, w2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w2
	_ = fileSummarizeMulti(jobsToChan(jobs))
	_ = w2.Close()
	os.Stdout = oldStdout
	_, _ = stdoutBuf.ReadFrom(r2)
	_ = r2.Close()

	got, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != unbounded {
		t.Fatalf("bounded csv-stream file content differs from unbounded stdout\nunbounded:\n%s\nbounded file:\n%s", unbounded, got)
	}
	if stdoutBuf.Len() != 0 {
		t.Fatalf("bounded csv-stream with file dest should not write to stdout, got %q", stdoutBuf.String())
	}

	// Rows after the header must be sorted by filename for --sort name.
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected header + rows, got %q", got)
	}
	var names []string
	for _, line := range lines[1:] {
		parts := strings.Split(line, ",")
		if len(parts) < 3 {
			t.Fatalf("bad csv-stream row: %q", line)
		}
		names = append(names, strings.Trim(parts[2], "\""))
	}
	if !(names[0] == "a.go" && names[1] == "b.go" && names[2] == "c.py") {
		t.Fatalf("csv-stream rows not sorted by name: %v", names)
	}
}

func TestBoundedMemoryStatsLine(t *testing.T) {
	resetBoundedMemoryFlags(t)
	SortBy = "name"
	FormatMulti = "json:stdout"
	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = true

	oldStderr := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	_ = fileSummarizeMulti(jobsToChan(sampleJobs()))
	_ = w.Close()
	os.Stderr = oldStderr

	var stderrBuf bytes.Buffer
	_, _ = stderrBuf.ReadFrom(r)
	_ = r.Close()

	lines := strings.Split(strings.TrimSpace(stderrBuf.String()), "\n")
	var statsLine string
	for _, line := range lines {
		if strings.HasPrefix(line, "bounded-memory:") {
			if statsLine != "" {
				t.Fatalf("expected exactly one bounded-memory stats line, got multiple:\n%s", stderrBuf.String())
			}
			statsLine = line
		}
	}
	if statsLine == "" {
		t.Fatalf("missing bounded-memory stats line, stderr=%q", stderrBuf.String())
	}
	re := regexp.MustCompile(`^bounded-memory: spills=(\d+) peak_in_memory_files=(\d+)$`)
	m := re.FindStringSubmatch(statsLine)
	if m == nil {
		t.Fatalf("stats line format mismatch: %q", statsLine)
	}
	var spills, peak int
	fmt.Sscanf(m[1], "%d", &spills)
	fmt.Sscanf(m[2], "%d", &peak)
	if spills <= 0 {
		t.Fatalf("expected spills>0 with max=1, got %d", spills)
	}
	if peak != 1 {
		t.Fatalf("expected peak_in_memory_files=1, got %d", peak)
	}
}

func TestBoundedMemoryTabularTotalsMatch(t *testing.T) {
	resetBoundedMemoryFlags(t)
	SortBy = "name"
	FormatMulti = "tabular:stdout"

	jobs := sampleJobs()
	unbounded := fileSummarizeMulti(jobsToChan(jobs))

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(jobsToChan(jobs))

	unTotal := extractTabularTotal(unbounded)
	bdTotal := extractTabularTotal(bounded)
	if unTotal == "" || unTotal != bdTotal {
		t.Fatalf("tabular totals mismatch\nunbounded total line: %q\nbounded total line: %q", unTotal, bdTotal)
	}
}

func extractTabularTotal(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "Total") && !strings.Contains(line, "Language") {
			return strings.Join(strings.Fields(line), " ")
		}
	}
	return ""
}

func TestBoundedMemorySpillDirCreatedAndExcluded(t *testing.T) {
	prevDeny := append([]string(nil), PathDenyList...)
	prevBM := BoundedMemory
	prevDir := BoundedMemoryDir
	prevMax := BoundedMemoryMaxInMemoryFiles
	prevMulti := FormatMulti
	t.Cleanup(func() {
		PathDenyList = prevDeny
		BoundedMemory = prevBM
		BoundedMemoryDir = prevDir
		BoundedMemoryMaxInMemoryFiles = prevMax
		FormatMulti = prevMulti
	})

	root := t.TempDir()
	spill := filepath.Join(root, "scc-spill-dir")
	// Deliberately do not create spill yet — processFlags should mkdir it.
	BoundedMemory = true
	BoundedMemoryDir = spill
	BoundedMemoryMaxInMemoryFiles = 2
	FormatMulti = "json:stdout"

	processFlags()

	info, err := os.Stat(spill)
	if err != nil {
		t.Fatalf("spill dir not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("spill path is not a directory")
	}

	found := false
	base := filepath.Base(spill)
	for _, d := range PathDenyList {
		if d == spill || d == filepath.Clean(spill) || d == base {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("spill dir not added to PathDenyList: %v", PathDenyList)
	}
}
