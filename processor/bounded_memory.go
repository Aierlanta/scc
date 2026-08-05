// SPDX-License-Identifier: MIT

package processor

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// spillRecord is the on-disk form of a FileJob. Only fields needed by
// formatters are persisted; Content and other transient buffers are dropped.
type spillRecord struct {
	Language           string  `json:"Language"`
	Filename           string  `json:"Filename"`
	Extension          string  `json:"Extension"`
	Location           string  `json:"Location"`
	Symlocation        string  `json:"Symlocation"`
	Bytes              int64   `json:"Bytes"`
	Lines              int64   `json:"Lines"`
	Code               int64   `json:"Code"`
	Comment            int64   `json:"Comment"`
	Blank              int64   `json:"Blank"`
	Complexity         int64   `json:"Complexity"`
	Cognitive          int64   `json:"Cognitive"`
	WeightedComplexity float64 `json:"WeightedComplexity"`
	Binary             bool    `json:"Binary"`
	Minified           bool    `json:"Minified"`
	Generated          bool    `json:"Generated"`
	Uloc               int     `json:"Uloc"`
	LineLength         []int   `json:"LineLength,omitempty"`
}

// spillEntry tracks a spilled file on disk. Only sort keys are kept in memory
// so replaying/sorting does not retain full FileJob records beyond the cap.
type spillEntry struct {
	path       string
	Language   string
	Location   string
	Filename   string
	Lines      int64
	Code       int64
	Comment    int64
	Blank      int64
	Complexity int64
	Cognitive  int64
	Bytes      int64
}

// boundedFileCollector keeps at most max FileJob records in memory, spilling
// the oldest to BoundedMemoryDir whenever adding another would exceed the cap.
type boundedFileCollector struct {
	dir     string
	max     int
	current []*FileJob
	spilled []spillEntry
	spills  int
	peak    int
	seq     int
}

func prepareBoundedMemory() error {
	if !BoundedMemory {
		return nil
	}
	if strings.TrimSpace(BoundedMemoryDir) == "" {
		return fmt.Errorf("--bounded-memory-dir is required when --bounded-memory is enabled")
	}
	if BoundedMemoryMaxInMemoryFiles <= 0 {
		return fmt.Errorf("--bounded-memory-max-in-memory-files must be > 0 when --bounded-memory is enabled")
	}
	if err := os.MkdirAll(BoundedMemoryDir, 0755); err != nil {
		return fmt.Errorf("unable to create bounded-memory directory %s: %w", BoundedMemoryDir, err)
	}
	excludeBoundedMemoryDirFromScan()
	return nil
}

// excludeBoundedMemoryDirFromScan keeps spilled intermediates out of the count
// when the spill directory sits inside a scanned path.
func excludeBoundedMemoryDirFromScan() {
	absSpill, err := filepath.Abs(BoundedMemoryDir)
	if err != nil {
		absSpill = BoundedMemoryDir
	}
	base := filepath.Base(absSpill)
	if base != "" && base != "." && base != string(filepath.Separator) {
		PathDenyList = append(PathDenyList, base)
	}
	// Also match the full path so a same-named directory elsewhere is not the
	// only exclusion mechanism when the walker sees the spill location.
	escaped := regexp.QuoteMeta(absSpill)
	Exclude = append(Exclude, "^"+escaped+"(/|$)")
}

func newBoundedFileCollector(dir string, max int) (*boundedFileCollector, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	return &boundedFileCollector{dir: dir, max: max}, nil
}

func fileJobToSpill(job *FileJob) spillRecord {
	return spillRecord{
		Language:           job.Language,
		Filename:           job.Filename,
		Extension:          job.Extension,
		Location:           job.Location,
		Symlocation:        job.Symlocation,
		Bytes:              job.Bytes,
		Lines:              job.Lines,
		Code:               job.Code,
		Comment:            job.Comment,
		Blank:              job.Blank,
		Complexity:         job.Complexity,
		Cognitive:          job.Cognitive,
		WeightedComplexity: job.WeightedComplexity,
		Binary:             job.Binary,
		Minified:           job.Minified,
		Generated:          job.Generated,
		Uloc:               job.Uloc,
		LineLength:         slices.Clone(job.LineLength),
	}
}

func spillToFileJob(rec spillRecord) *FileJob {
	return &FileJob{
		Language:           rec.Language,
		Filename:           rec.Filename,
		Extension:          rec.Extension,
		Location:           rec.Location,
		Symlocation:        rec.Symlocation,
		Bytes:              rec.Bytes,
		Lines:              rec.Lines,
		Code:               rec.Code,
		Comment:            rec.Comment,
		Blank:              rec.Blank,
		Complexity:         rec.Complexity,
		Cognitive:          rec.Cognitive,
		WeightedComplexity: rec.WeightedComplexity,
		Binary:             rec.Binary,
		Minified:           rec.Minified,
		Generated:          rec.Generated,
		Uloc:               rec.Uloc,
		LineLength:         slices.Clone(rec.LineLength),
	}
}

func releaseFileJobBuffers(job *FileJob) {
	job.Content = nil
	job.Hash = nil
	job.Callback = nil
	job.ContentByteType = nil
	job.ComplexityLine = nil
	job.CognitiveLine = nil
}

func (c *boundedFileCollector) Add(job *FileJob) error {
	releaseFileJobBuffers(job)

	if len(c.current) >= c.max {
		if err := c.spillOldest(); err != nil {
			return err
		}
	}
	c.current = append(c.current, job)
	if len(c.current) > c.peak {
		c.peak = len(c.current)
	}
	return nil
}

func (c *boundedFileCollector) spillOldest() error {
	job := c.current[0]
	c.current = c.current[1:]

	c.seq++
	path := filepath.Join(c.dir, fmt.Sprintf("spill-%06d.json", c.seq))
	rec := fileJobToSpill(job)
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return fmt.Errorf("refusing to write empty spill record to %s", path)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		return err
	}

	c.spilled = append(c.spilled, spillEntry{
		path:       path,
		Language:   rec.Language,
		Location:   rec.Location,
		Filename:   rec.Filename,
		Lines:      rec.Lines,
		Code:       rec.Code,
		Comment:    rec.Comment,
		Blank:      rec.Blank,
		Complexity: rec.Complexity,
		Cognitive:  rec.Cognitive,
		Bytes:      rec.Bytes,
	})
	c.spills++
	return nil
}

func loadSpillFile(path string) (*FileJob, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rec spillRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	return spillToFileJob(rec), nil
}

func (c *boundedFileCollector) Collect(input chan *FileJob) error {
	for job := range input {
		if err := c.Add(job); err != nil {
			return err
		}
	}
	return nil
}

// FeedChan replays spilled then in-memory jobs in arrival order, loading at
// most one spilled FileJob at a time.
func (c *boundedFileCollector) FeedChan() chan *FileJob {
	ch := make(chan *FileJob, 1)
	go func() {
		defer close(ch)
		for _, entry := range c.spilled {
			job, err := loadSpillFile(entry.path)
			if err != nil {
				fmt.Fprintf(os.Stderr, "bounded-memory: failed to read spill %s: %s\n", entry.path, err)
				continue
			}
			ch <- job
		}
		for _, job := range c.current {
			ch <- job
		}
	}()
	return ch
}

type sortableFile struct {
	job   *FileJob
	entry *spillEntry
}

func (s sortableFile) sortJob() *FileJob {
	if s.job != nil {
		return s.job
	}
	// Lightweight stand-in used only for compareFileJobs; full record stays on disk.
	return &FileJob{
		Language:   s.entry.Language,
		Location:   s.entry.Location,
		Filename:   s.entry.Filename,
		Lines:      s.entry.Lines,
		Code:       s.entry.Code,
		Comment:    s.entry.Comment,
		Blank:      s.entry.Blank,
		Complexity: s.entry.Complexity,
		Cognitive:  s.entry.Cognitive,
		Bytes:      s.entry.Bytes,
	}
}

func (s sortableFile) loadJob() (*FileJob, error) {
	if s.job != nil {
		return s.job, nil
	}
	return loadSpillFile(s.entry.path)
}

func (c *boundedFileCollector) allSortable() []sortableFile {
	out := make([]sortableFile, 0, len(c.spilled)+len(c.current))
	for i := range c.spilled {
		out = append(out, sortableFile{entry: &c.spilled[i]})
	}
	for _, job := range c.current {
		out = append(out, sortableFile{job: job})
	}
	return out
}

func sortSortableFiles(files []sortableFile) {
	slices.SortFunc(files, func(a, b sortableFile) int {
		return compareFileJobs(a.sortJob(), b.sortJob())
	})
}

func compareFileJobs(a, b *FileJob) int {
	switch strings.ToLower(SortBy) {
	case "name", "names":
		if order := strings.Compare(a.Filename, b.Filename); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "language", "languages", "lang", "langs":
		if order := strings.Compare(a.Language, b.Language); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "line", "lines":
		if order := cmp.Compare(b.Lines, a.Lines); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "blank", "blanks":
		if order := cmp.Compare(b.Blank, a.Blank); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "code", "codes":
		if order := cmp.Compare(b.Code, a.Code); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "comment", "comments":
		if order := cmp.Compare(b.Comment, a.Comment); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "complexity", "complexitys", "comp":
		if order := cmp.Compare(activeComplexity(b.Complexity, b.Cognitive), activeComplexity(a.Complexity, a.Cognitive)); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "cognitive", "cognitives", "cog":
		if order := cmp.Compare(b.Cognitive, a.Cognitive); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	case "byte", "bytes":
		if order := cmp.Compare(b.Bytes, a.Bytes); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	default: // files / unspecified — match per-file CSV default (filename)
		if order := strings.Compare(a.Filename, b.Filename); order != 0 {
			return order
		}
		return strings.Compare(a.Location, b.Location)
	}
}

func sortFileJobs(jobs []*FileJob) {
	slices.SortFunc(jobs, compareFileJobs)
}

// FeedChanSorted yields jobs one at a time in SortBy order without loading more
// than one deserialized spill record beyond the in-memory window.
func (c *boundedFileCollector) FeedChanSorted() chan *FileJob {
	ch := make(chan *FileJob, 1)
	go func() {
		defer close(ch)
		files := c.allSortable()
		sortSortableFiles(files)
		for _, f := range files {
			job, err := f.loadJob()
			if err != nil {
				fmt.Fprintf(os.Stderr, "bounded-memory: failed to read spill: %s\n", err)
				continue
			}
			ch <- job
		}
	}()
	return ch
}

func (c *boundedFileCollector) writeStats(w io.Writer) {
	fmt.Fprintf(w, "bounded-memory: spills=%d peak_in_memory_files=%d\n", c.spills, c.peak)
}
