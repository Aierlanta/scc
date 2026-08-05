// SPDX-License-Identifier: MIT

package processor

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func fixtureJobs() []*FileJob {
	return []*FileJob{
		{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Complexity: 2, Bytes: 100, Uloc: 8},
		{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 20, Code: 15, Comment: 2, Blank: 3, Complexity: 4, Bytes: 200, Uloc: 15},
		{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 5, Code: 4, Comment: 0, Blank: 1, Complexity: 1, Bytes: 50, Uloc: 4},
	}
}

func feedJobs(jobs []*FileJob) chan *FileJob {
	ch := make(chan *FileJob, len(jobs))
	for _, j := range jobs {
		// Copy so mutations in one path do not affect the other.
		cp := *j
		ch <- &cp
	}
	close(ch)
	return ch
}

func withBoundedMemory(t *testing.T, max int, stats bool) (spillDir string, restore func()) {
	t.Helper()
	spillDir = t.TempDir()

	prevEnabled := BoundedMemory
	prevDir := BoundedMemoryDir
	prevMax := BoundedMemoryMaxInMemoryFiles
	prevStats := BoundedMemoryStats
	prevFormatMulti := FormatMulti
	prevSort := SortBy
	prevFiles := Files

	BoundedMemory = true
	BoundedMemoryDir = spillDir
	BoundedMemoryMaxInMemoryFiles = max
	BoundedMemoryStats = stats

	return spillDir, func() {
		BoundedMemory = prevEnabled
		BoundedMemoryDir = prevDir
		BoundedMemoryMaxInMemoryFiles = prevMax
		BoundedMemoryStats = prevStats
		FormatMulti = prevFormatMulti
		SortBy = prevSort
		Files = prevFiles
	}
}

func TestBoundedCollectorRespectsMaxAndSpills(t *testing.T) {
	dir := t.TempDir()
	c, err := newBoundedFileCollector(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range fixtureJobs() {
		cp := *j
		if err := c.Add(&cp); err != nil {
			t.Fatal(err)
		}
	}
	if c.peak != 1 {
		t.Fatalf("peak_in_memory_files=%d, want 1", c.peak)
	}
	if c.spills == 0 {
		t.Fatal("expected spills > 0 when max=1 with multiple files")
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
		t.Fatal("expected at least one non-empty spill file left in spill dir")
	}
}

func TestBoundedMemoryJSONMatchesUnbounded(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, false)
	defer restore()

	FormatMulti = "json:stdout"
	SortBy = "name"
	Files = false

	jobs := fixtureJobs()

	BoundedMemory = false
	unbounded := fileSummarizeMulti(feedJobs(jobs))

	BoundedMemory = true
	bounded := fileSummarizeMulti(feedJobs(jobs))

	if unbounded != bounded {
		t.Fatalf("json output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestBoundedMemoryJSON2MatchesUnbounded(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, false)
	defer restore()

	FormatMulti = "json2:stdout"
	SortBy = "name"
	Files = false
	Locomo = false
	Cocomo = false

	jobs := fixtureJobs()

	BoundedMemory = false
	unbounded := fileSummarizeMulti(feedJobs(jobs))

	BoundedMemory = true
	bounded := fileSummarizeMulti(feedJobs(jobs))

	if unbounded != bounded {
		t.Fatalf("json2 output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestBoundedMemoryCSVMatchesUnbounded(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, false)
	defer restore()

	FormatMulti = "csv:stdout"
	SortBy = "name"
	Files = false

	jobs := fixtureJobs()

	BoundedMemory = false
	unbounded := fileSummarizeMulti(feedJobs(jobs))

	BoundedMemory = true
	bounded := fileSummarizeMulti(feedJobs(jobs))

	if unbounded != bounded {
		t.Fatalf("csv output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestBoundedMemoryCSVStreamMatchesUnboundedSorted(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, false)
	defer restore()

	FormatMulti = "csv-stream:stdout"
	SortBy = "name"
	Files = false

	jobs := fixtureJobs()

	var unboundedBuf, boundedBuf bytes.Buffer
	oldStdout := os.Stdout

	r1, w1, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w1
	BoundedMemory = false
	_ = fileSummarizeMulti(feedJobs(jobs))
	_ = w1.Close()
	os.Stdout = oldStdout
	_, _ = unboundedBuf.ReadFrom(r1)
	_ = r1.Close()

	r2, w2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w2
	BoundedMemory = true
	_ = fileSummarizeMulti(feedJobs(jobs))
	_ = w2.Close()
	os.Stdout = oldStdout
	_, _ = boundedBuf.ReadFrom(r2)
	_ = r2.Close()

	if unboundedBuf.String() != boundedBuf.String() {
		t.Fatalf("csv-stream mismatch\nunbounded:\n%s\nbounded:\n%s", unboundedBuf.String(), boundedBuf.String())
	}

	// Sorted by filename: a.go then b.go then c.py
	lines := strings.Split(strings.TrimSpace(boundedBuf.String()), "\n")
	if len(lines) < 4 {
		t.Fatalf("expected header + 3 rows, got %q", boundedBuf.String())
	}
	if !strings.Contains(lines[1], "a.go") || !strings.Contains(lines[2], "b.go") || !strings.Contains(lines[3], "c.py") {
		t.Fatalf("csv-stream not sorted by name:\n%s", boundedBuf.String())
	}
}

func TestBoundedMemoryCSVStreamHonorsFileDestination(t *testing.T) {
	spillDir, restore := withBoundedMemory(t, 1, false)
	defer restore()

	outFile := filepath.Join(spillDir, "out.csv")
	FormatMulti = "csv-stream:" + outFile
	SortBy = "name"

	BoundedMemory = true
	_ = fileSummarizeMulti(feedJobs(fixtureJobs()))

	data, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 {
		t.Fatal("expected csv-stream bytes written to destination file")
	}
	if !bytes.Contains(data, []byte("Language,Provider,Filename")) {
		t.Fatalf("unexpected csv-stream file contents: %s", data)
	}
	if !bytes.Contains(data, []byte("a.go")) {
		t.Fatalf("missing sorted row in file: %s", data)
	}
}

func TestBoundedMemoryTabularTotalsMatch(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, false)
	defer restore()

	FormatMulti = "tabular:stdout"
	SortBy = "name"
	Files = false
	Ci = true
	Cocomo = true // disable COCOMO noise? Cocomo false means show it... Cocomo toggles off when true
	// Looking at processor: Cocomo toggles the COCOMO calculation - when true, remove it.
	Cocomo = true
	Size = true
	defer func() { Ci = false; Cocomo = false; Size = false }()

	jobs := fixtureJobs()

	BoundedMemory = false
	unbounded := fileSummarizeMulti(feedJobs(jobs))

	BoundedMemory = true
	bounded := fileSummarizeMulti(feedJobs(jobs))

	uSum := extractTabularSumCode(unbounded)
	bSum := extractTabularSumCode(bounded)
	if uSum == "" || uSum != bSum {
		t.Fatalf("tabular totals mismatch unbounded=%q bounded=%q\n%s\n---\n%s", uSum, bSum, unbounded, bounded)
	}
}

func extractTabularSumCode(out string) string {
	// Look for the Total row and return it for comparison of aggregate counts.
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Total") {
			return strings.Join(strings.Fields(line), " ")
		}
	}
	return ""
}

func TestBoundedMemoryStatsLine(t *testing.T) {
	_, restore := withBoundedMemory(t, 1, true)
	defer restore()

	FormatMulti = "json:stdout"
	SortBy = "name"

	var stderr bytes.Buffer
	oldErr := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w

	BoundedMemory = true
	_ = fileSummarizeMulti(feedJobs(fixtureJobs()))

	_ = w.Close()
	os.Stderr = oldErr
	_, _ = stderr.ReadFrom(r)
	_ = r.Close()

	lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
	var statsLine string
	for _, line := range lines {
		if strings.HasPrefix(line, "bounded-memory:") {
			if statsLine != "" {
				t.Fatalf("expected exactly one bounded-memory stats line, got multiple:\n%s", stderr.String())
			}
			statsLine = line
		}
	}
	if statsLine == "" {
		t.Fatalf("missing bounded-memory stats line in stderr: %q", stderr.String())
	}
	re := regexp.MustCompile(`^bounded-memory: spills=(\d+) peak_in_memory_files=(\d+)$`)
	m := re.FindStringSubmatch(statsLine)
	if m == nil {
		t.Fatalf("stats line format mismatch: %q", statsLine)
	}
	if m[1] == "0" {
		t.Fatalf("expected spills>0 for max=1, got %s", statsLine)
	}
	if m[2] != "1" {
		t.Fatalf("expected peak_in_memory_files=1, got %s", statsLine)
	}
}

func TestPrepareBoundedMemoryValidation(t *testing.T) {
	prevEnabled := BoundedMemory
	prevDir := BoundedMemoryDir
	prevMax := BoundedMemoryMaxInMemoryFiles
	defer func() {
		BoundedMemory = prevEnabled
		BoundedMemoryDir = prevDir
		BoundedMemoryMaxInMemoryFiles = prevMax
	}()

	BoundedMemory = true
	BoundedMemoryDir = ""
	BoundedMemoryMaxInMemoryFiles = 1
	if err := prepareBoundedMemory(); err == nil {
		t.Fatal("expected error when dir missing")
	}

	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 0
	if err := prepareBoundedMemory(); err == nil {
		t.Fatal("expected error when max <= 0")
	}

	BoundedMemoryMaxInMemoryFiles = 2
	missing := filepath.Join(t.TempDir(), "nested", "spill")
	BoundedMemoryDir = missing
	if err := prepareBoundedMemory(); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(missing); err != nil || !st.IsDir() {
		t.Fatalf("expected spill dir to be created: %v", err)
	}
}

func TestExcludeBoundedMemoryDirFromScan(t *testing.T) {
	prevDeny := append([]string{}, PathDenyList...)
	prevExclude := append([]string{}, Exclude...)
	prevDir := BoundedMemoryDir
	defer func() {
		PathDenyList = prevDeny
		Exclude = prevExclude
		BoundedMemoryDir = prevDir
	}()

	BoundedMemoryDir = filepath.Join(t.TempDir(), "myspill")
	_ = os.MkdirAll(BoundedMemoryDir, 0755)
	excludeBoundedMemoryDirFromScan()

	found := false
	for _, d := range PathDenyList {
		if d == "myspill" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected myspill in PathDenyList, got %v", PathDenyList)
	}
	if len(Exclude) == 0 {
		t.Fatal("expected Exclude regex for spill path")
	}
}
