// SPDX-License-Identifier: MIT

package processor

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBoundedMemoryStoreSpillsAndReplays(t *testing.T) {
	dir := t.TempDir()
	store := newBoundedMemoryStore(dir, 1)

	input := make(chan *FileJob, 3)
	input <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 1, Code: 1}
	input <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 2, Code: 2}
	input <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 3, Code: 3}
	close(input)

	if err := store.Collect(input); err != nil {
		t.Fatal(err)
	}

	if store.spills == 0 {
		t.Fatalf("expected spills > 0 with max=1 and 3 files, got %d", store.spills)
	}
	if store.peak != 1 {
		t.Fatalf("expected peak_in_memory_files=1, got %d", store.peak)
	}
	if store.inMemory != 1 {
		t.Fatalf("expected 1 in-memory record after collect, got %d", store.inMemory)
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
		t.Fatal("expected at least one non-empty spill file in spill directory")
	}

	var names []string
	for job := range store.OpenChannel() {
		names = append(names, job.Filename)
	}
	if strings.Join(names, ",") != "a.go,b.go,c.py" {
		t.Fatalf("replay order mismatch: %v", names)
	}

	// Spill files must still exist after replay (not deleted before process exit).
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("spill files were deleted before process exit")
	}
}

func TestBoundedMemoryStoreRespectsMax(t *testing.T) {
	dir := t.TempDir()
	store := newBoundedMemoryStore(dir, 2)

	for i := 0; i < 5; i++ {
		name := string(rune('a'+i)) + ".go"
		job := &FileJob{
			Language: "Go",
			Filename: name,
			Location: name,
			Lines:    int64(i + 1),
			Content:  []byte("package main\n"),
		}
		if err := store.Add(job); err != nil {
			t.Fatal(err)
		}
		if store.inMemory > 2 {
			t.Fatalf("in-memory count %d exceeded max 2", store.inMemory)
		}
	}
	if store.spills != 3 {
		t.Fatalf("expected 3 spills, got %d", store.spills)
	}
	if store.peak != 2 {
		t.Fatalf("expected peak 2, got %d", store.peak)
	}
}

func resetBoundedMemoryGlobals(t *testing.T) {
	t.Helper()
	prevFormatMulti := FormatMulti
	prevBounded := BoundedMemory
	prevDir := BoundedMemoryDir
	prevMax := BoundedMemoryMaxInMemoryFiles
	prevStats := BoundedMemoryStats
	prevSortBy := SortBy
	prevCocomo := Cocomo
	prevSize := Size
	prevComplexity := Complexity
	prevDeny := append([]string(nil), PathDenyList...)
	t.Cleanup(func() {
		FormatMulti = prevFormatMulti
		BoundedMemory = prevBounded
		BoundedMemoryDir = prevDir
		BoundedMemoryMaxInMemoryFiles = prevMax
		BoundedMemoryStats = prevStats
		SortBy = prevSortBy
		Cocomo = prevCocomo
		Size = prevSize
		Complexity = prevComplexity
		PathDenyList = prevDeny
	})
}

func TestFileSummarizeMultiBoundedJSONMatchesUnbounded(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 4)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Bytes: 100, Complexity: 2}
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 5, Code: 4, Comment: 0, Blank: 1, Bytes: 50, Complexity: 1}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 7, Code: 6, Comment: 1, Blank: 0, Bytes: 70, Complexity: 3}
		close(ch)
		return ch
	}

	FormatMulti = "json:stdout"
	BoundedMemory = false
	unbounded := fileSummarizeMulti(makeJobs())

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = false
	bounded := fileSummarizeMulti(makeJobs())

	if unbounded != bounded {
		t.Fatalf("json output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestFileSummarizeMultiBoundedCSVMatchesUnbounded(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Bytes: 100, Complexity: 2, Uloc: 8}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 7, Code: 6, Comment: 1, Blank: 0, Bytes: 70, Complexity: 3, Uloc: 6}
		close(ch)
		return ch
	}

	FormatMulti = "csv:stdout"
	BoundedMemory = false
	unbounded := fileSummarizeMulti(makeJobs())

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(makeJobs())

	if unbounded != bounded {
		t.Fatalf("csv output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestFileSummarizeMultiBoundedCSVStreamFileDestination(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "dir/b.go", Lines: 2, Code: 2, Bytes: 20, Uloc: 2}
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "dir/a.go", Lines: 1, Code: 1, Bytes: 10, Uloc: 1}
		close(ch)
		return ch
	}

	// Simulate CLI default --sort files; this must not reorder csv-stream rows.
	SortBy = "files"

	// Capture unbounded csv-stream stdout bytes.
	FormatMulti = "csv-stream:stdout"
	BoundedMemory = false
	originStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	_ = fileSummarizeMulti(makeJobs())
	_ = w.Close()
	os.Stdout = originStdout
	unboundedOut, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatal(err)
	}

	outFile := filepath.Join(t.TempDir(), "out.csv")
	FormatMulti = "csv-stream:" + outFile
	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	_ = fileSummarizeMulti(makeJobs())

	got, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(unboundedOut) {
		t.Fatalf("csv-stream file content mismatch\nunbounded stdout:\n%s\nbounded file:\n%s", unboundedOut, got)
	}
	// Collection order preserved (b then a), not filename-sorted.
	if !strings.Contains(string(got), "b.go") || strings.Index(string(got), "b.go") > strings.Index(string(got), "a.go") {
		t.Fatalf("expected collection order b.go then a.go, got %q", got)
	}
}

func TestFormatCSVStreamSorted(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	ch := make(chan *FileJob, 2)
	ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 20, Code: 20}
	ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 10}
	close(ch)

	SortBy = "lines"
	out := formatCSVStream(ch, csvStreamShouldSort())

	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected header + 2 rows, got %d lines: %q", len(lines), out)
	}
	// Sorted by lines descending => 20 then 10
	if !strings.Contains(lines[1], "b.go") || !strings.Contains(lines[1], ",20,") {
		t.Fatalf("expected b.go (20 lines) first, got %q", lines[1])
	}
	if !strings.Contains(lines[2], "a.go") || !strings.Contains(lines[2], ",10,") {
		t.Fatalf("expected a.go (10 lines) second, got %q", lines[2])
	}
}

func TestCSVStreamShouldSortIgnoresDefaultFiles(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	SortBy = "files"
	if csvStreamShouldSort() {
		t.Fatal("default --sort files must not reorder csv-stream rows")
	}
	SortBy = "lines"
	if !csvStreamShouldSort() {
		t.Fatal("explicit --sort lines must reorder csv-stream rows")
	}
}

func TestFileSummarizeMultiBoundedCSVStreamSortedMatchesUnbounded(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 20, Code: 20, Bytes: 20, Uloc: 20}
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 10, Bytes: 10, Uloc: 10}
		close(ch)
		return ch
	}

	SortBy = "lines"
	FormatMulti = "csv-stream:stdout"

	originStdout := os.Stdout
	capture := func() string {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stdout = w
		_ = fileSummarizeMulti(makeJobs())
		_ = w.Close()
		os.Stdout = originStdout
		out, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}

	BoundedMemory = false
	unbounded := capture()

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := capture()

	if unbounded != bounded {
		t.Fatalf("sorted csv-stream mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
	lines := strings.Split(strings.TrimSpace(unbounded), "\n")
	if len(lines) != 3 || !strings.Contains(lines[1], "b.go") || !strings.Contains(lines[2], "a.go") {
		t.Fatalf("expected lines-desc order, got %q", unbounded)
	}
}

func TestFileSummarizeMultiBoundedJSON2MatchesUnbounded(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Bytes: 100, Complexity: 2}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 7, Code: 6, Comment: 1, Blank: 0, Bytes: 70, Complexity: 3}
		close(ch)
		return ch
	}

	FormatMulti = "json2:stdout"
	BoundedMemory = false
	unbounded := fileSummarizeMulti(makeJobs())

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(makeJobs())

	if unbounded != bounded {
		t.Fatalf("json2 output mismatch\nunbounded:\n%s\nbounded:\n%s", unbounded, bounded)
	}
}

func TestSetupBoundedMemoryValidation(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	BoundedMemory = true
	BoundedMemoryDir = ""
	BoundedMemoryMaxInMemoryFiles = 1
	if err := setupBoundedMemory(); err == nil {
		t.Fatal("expected error when dir is empty")
	}

	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 0
	if err := setupBoundedMemory(); err == nil {
		t.Fatal("expected error when max <= 0")
	}

	BoundedMemoryMaxInMemoryFiles = 2
	dir := filepath.Join(t.TempDir(), "nested", "spill")
	BoundedMemoryDir = dir
	PathDenyList = []string{".git"}
	if err := setupBoundedMemory(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("expected spill dir to be created: %v", err)
	}
	found := false
	for _, p := range PathDenyList {
		if p == BoundedMemoryDir {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected spill dir on PathDenyList, got %v", PathDenyList)
	}
}

func TestFileSummarizeMultiBoundedTabularTotals(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 10, Code: 8, Comment: 1, Blank: 1, Bytes: 100, Complexity: 2}
		ch <- &FileJob{Language: "Python", Filename: "c.py", Location: "c.py", Lines: 7, Code: 6, Comment: 1, Blank: 0, Bytes: 70, Complexity: 3}
		close(ch)
		return ch
	}

	Complexity = false
	Cocomo = true // disables COCOMO footer for stable totals comparison
	Size = true
	FormatMulti = "tabular:stdout"
	BoundedMemory = false
	unbounded := fileSummarizeMulti(makeJobs())

	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	bounded := fileSummarizeMulti(makeJobs())

	unTotal := extractTabularTotal(unbounded)
	bdTotal := extractTabularTotal(bounded)
	if unTotal == "" || unTotal != bdTotal {
		t.Fatalf("tabular totals mismatch unbounded=%q bounded=%q\n%s\n%s", unTotal, bdTotal, unbounded, bounded)
	}
}

func extractTabularTotal(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Total") {
			return strings.Join(strings.Fields(line), " ")
		}
	}
	return ""
}

func TestBoundedMemoryStatsLine(t *testing.T) {
	resetBoundedMemoryGlobals(t)

	makeJobs := func() chan *FileJob {
		ch := make(chan *FileJob, 3)
		ch <- &FileJob{Language: "Go", Filename: "a.go", Location: "a.go", Lines: 1, Code: 1}
		ch <- &FileJob{Language: "Go", Filename: "b.go", Location: "b.go", Lines: 2, Code: 2}
		close(ch)
		return ch
	}

	FormatMulti = "json:stdout"
	BoundedMemory = true
	BoundedMemoryDir = t.TempDir()
	BoundedMemoryMaxInMemoryFiles = 1
	BoundedMemoryStats = true

	originStderr := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	_ = fileSummarizeMulti(makeJobs())
	_ = w.Close()
	os.Stderr = originStderr

	stderrOut, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatal(err)
	}
	var statsLine string
	for _, line := range strings.Split(string(stderrOut), "\n") {
		if strings.HasPrefix(line, "bounded-memory:") {
			if statsLine != "" {
				t.Fatalf("expected exactly one bounded-memory stats line, got multiple: %q", stderrOut)
			}
			statsLine = line
		}
	}
	if statsLine == "" {
		t.Fatalf("expected bounded-memory stats line, stderr=%q", stderrOut)
	}
	if !strings.Contains(statsLine, "spills=") || !strings.Contains(statsLine, "peak_in_memory_files=") {
		t.Fatalf("stats line missing fields: %q", statsLine)
	}
	if !strings.Contains(statsLine, "spills=1") {
		t.Fatalf("expected spills=1, got %q", statsLine)
	}
	if !strings.Contains(statsLine, "peak_in_memory_files=1") {
		t.Fatalf("expected peak_in_memory_files=1, got %q", statsLine)
	}
}
