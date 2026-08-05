// SPDX-License-Identifier: MIT

package processor

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Bounded-memory mode variables (opt-in via CLI).
var (
	// BoundedMemory enables spilling per-file results during --format-multi.
	BoundedMemory bool
	// BoundedMemoryDir is the directory used for spill files (required when enabled).
	BoundedMemoryDir string
	// BoundedMemoryMaxInMemoryFiles is the maximum number of file records held in
	// memory at once (required when enabled, must be > 0).
	BoundedMemoryMaxInMemoryFiles int
	// BoundedMemoryStats emits a single stderr stats line when true.
	BoundedMemoryStats bool
)

// spillRecord is the on-disk form of a processed file's stats. Only fields needed
// by formatters are persisted so spill files stay small.
type spillRecord struct {
	Language           string  `json:"language"`
	Filename           string  `json:"filename"`
	Extension          string  `json:"extension"`
	Location           string  `json:"location"`
	Bytes              int64   `json:"bytes"`
	Lines              int64   `json:"lines"`
	Code               int64   `json:"code"`
	Comment            int64   `json:"comment"`
	Blank              int64   `json:"blank"`
	Complexity         int64   `json:"complexity"`
	Cognitive          int64   `json:"cognitive"`
	Uloc               int     `json:"uloc"`
	WeightedComplexity float64 `json:"weighted_complexity"`
	Binary             bool    `json:"binary"`
	Minified           bool    `json:"minified"`
	Generated          bool    `json:"generated"`
}

func fileJobToSpill(job *FileJob) spillRecord {
	return spillRecord{
		Language:           job.Language,
		Filename:           job.Filename,
		Extension:          job.Extension,
		Location:           job.Location,
		Bytes:              job.Bytes,
		Lines:              job.Lines,
		Code:               job.Code,
		Comment:            job.Comment,
		Blank:              job.Blank,
		Complexity:         job.Complexity,
		Cognitive:          job.Cognitive,
		Uloc:               job.Uloc,
		WeightedComplexity: job.WeightedComplexity,
		Binary:             job.Binary,
		Minified:           job.Minified,
		Generated:          job.Generated,
	}
}

func spillToFileJob(r spillRecord) *FileJob {
	return &FileJob{
		Language:           r.Language,
		Filename:           r.Filename,
		Extension:          r.Extension,
		Location:           r.Location,
		Bytes:              r.Bytes,
		Lines:              r.Lines,
		Code:               r.Code,
		Comment:            r.Comment,
		Blank:              r.Blank,
		Complexity:         r.Complexity,
		Cognitive:          r.Cognitive,
		Uloc:               r.Uloc,
		WeightedComplexity: r.WeightedComplexity,
		Binary:             r.Binary,
		Minified:           r.Minified,
		Generated:          r.Generated,
	}
}

// boundedFileStore keeps at most maxInMemory FileJob pointers in RAM and spills
// older records to a NDJSON file in dir whenever the limit would be exceeded.
type boundedFileStore struct {
	maxInMemory    int
	dir            string
	mem            []*FileJob
	spillPath      string
	spillFile      *os.File
	spillWriter    *bufio.Writer
	spills         int // number of records written to disk
	peakInMemory   int
	encoderScratch spillRecord
}

func newBoundedFileStore(dir string, maxInMemory int) (*boundedFileStore, error) {
	if maxInMemory <= 0 {
		return nil, fmt.Errorf("bounded-memory-max-in-memory-files must be > 0")
	}
	if dir == "" {
		return nil, fmt.Errorf("bounded-memory-dir is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create bounded-memory dir: %w", err)
	}

	return &boundedFileStore{
		maxInMemory: maxInMemory,
		dir:         dir,
		spillPath:   filepath.Join(dir, "scc-format-multi-spill.ndjson"),
	}, nil
}

func (s *boundedFileStore) add(job *FileJob) error {
	if len(s.mem) >= s.maxInMemory {
		if err := s.spillOne(s.mem[0]); err != nil {
			return err
		}
		s.mem[0] = nil
		s.mem = s.mem[1:]
	}
	s.mem = append(s.mem, job)
	if len(s.mem) > s.peakInMemory {
		s.peakInMemory = len(s.mem)
	}
	return nil
}

func (s *boundedFileStore) ensureSpillWriter() error {
	if s.spillWriter != nil {
		return nil
	}
	f, err := os.OpenFile(s.spillPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create spill file: %w", err)
	}
	s.spillFile = f
	s.spillWriter = bufio.NewWriter(f)
	return nil
}

func (s *boundedFileStore) spillOne(job *FileJob) error {
	if err := s.ensureSpillWriter(); err != nil {
		return err
	}
	s.encoderScratch = fileJobToSpill(job)
	if err := json.NewEncoder(s.spillWriter).Encode(&s.encoderScratch); err != nil {
		return fmt.Errorf("spill encode: %w", err)
	}
	s.spills++
	return nil
}

// finish flushes buffered spill writes. Spill files are intentionally kept for
// the lifetime of the process (and beyond).
func (s *boundedFileStore) finish() error {
	if s.spillWriter != nil {
		if err := s.spillWriter.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (s *boundedFileStore) closeWriters() error {
	if err := s.finish(); err != nil {
		return err
	}
	if s.spillFile != nil {
		return s.spillFile.Close()
	}
	return nil
}

// replay returns a channel that yields every stored file in arrival order,
// decoding spilled records one at a time so in-memory FileJob count stays
// within the configured bound (plus at most one transient decoded record).
func (s *boundedFileStore) replay() (chan *FileJob, error) {
	if err := s.finish(); err != nil {
		return nil, err
	}

	out := make(chan *FileJob, 1)
	go func() {
		defer close(out)

		if s.spills > 0 {
			f, err := os.Open(s.spillPath)
			if err != nil {
				printError(fmt.Sprintf("bounded-memory: open spill for replay: %s", err))
				return
			}
			defer f.Close()

			dec := json.NewDecoder(bufio.NewReader(f))
			for {
				var rec spillRecord
				if err := dec.Decode(&rec); err != nil {
					if err == io.EOF {
						break
					}
					printError(fmt.Sprintf("bounded-memory: decode spill: %s", err))
					return
				}
				out <- spillToFileJob(rec)
			}
		}

		for _, job := range s.mem {
			out <- job
		}
	}()
	return out, nil
}

// collectAll materializes every stored file. Used only when a full sort is
// required (csv-stream with sorting); callers must not retain the result beyond
// the formatting step.
func (s *boundedFileStore) collectAll() ([]*FileJob, error) {
	ch, err := s.replay()
	if err != nil {
		return nil, err
	}
	var all []*FileJob
	for job := range ch {
		all = append(all, job)
	}
	return all, nil
}

func (s *boundedFileStore) emitStats() {
	if !BoundedMemoryStats {
		return
	}
	fmt.Fprintf(os.Stderr, "bounded-memory: spills=%d peak_in_memory_files=%d\n", s.spills, s.peakInMemory)
}

// validateBoundedMemoryFlags checks required options when the mode is enabled.
func validateBoundedMemoryFlags() error {
	if !BoundedMemory {
		return nil
	}
	if BoundedMemoryDir == "" {
		return fmt.Errorf("--bounded-memory-dir is required when --bounded-memory is set")
	}
	if BoundedMemoryMaxInMemoryFiles <= 0 {
		return fmt.Errorf("--bounded-memory-max-in-memory-files is required when --bounded-memory is set and must be > 0")
	}
	return nil
}

// prepareBoundedMemoryDir creates the spill directory and excludes it from
// counting when it sits inside a scanned tree (matched by directory name, same
// as --exclude-dir).
func prepareBoundedMemoryDir() error {
	if !BoundedMemory {
		return nil
	}
	if err := os.MkdirAll(BoundedMemoryDir, 0o755); err != nil {
		return fmt.Errorf("could not create bounded-memory dir %q: %w", BoundedMemoryDir, err)
	}

	base := filepath.Base(filepath.Clean(BoundedMemoryDir))
	if base != "" && base != "." && base != string(filepath.Separator) {
		already := false
		for _, d := range PathDenyList {
			if d == base {
				already = true
				break
			}
		}
		if !already {
			PathDenyList = append(PathDenyList, base)
		}
	}
	return nil
}

// sortFileJobsForCSVStream sorts jobs the same way toCSVFiles sorts CSV rows so
// format-multi csv-stream output is deterministic and matches --sort.
func sortFileJobsForCSVStream(jobs []*FileJob) {
	slices.SortFunc(jobs, getFileJobCSVSortFunc(SortBy))
}

func getFileJobCSVSortFunc(sortBy string) func(a, b *FileJob) int {
	switch sortBy {
	case "name", "names":
		return func(a, b *FileJob) int {
			return strings.Compare(a.Filename, b.Filename)
		}
	case "language", "languages", "lang", "langs":
		return func(a, b *FileJob) int {
			return strings.Compare(a.Language, b.Language)
		}
	case "line", "lines":
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Lines, a.Lines)
		}
	case "blank", "blanks":
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Blank, a.Blank)
		}
	case "code", "codes":
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Code, a.Code)
		}
	case "comment", "comments":
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Comment, a.Comment)
		}
	case "complexity", "complexitys":
		return func(a, b *FileJob) int {
			av := a.Complexity
			bv := b.Complexity
			if Cognitive {
				av = a.Cognitive
				bv = b.Cognitive
			}
			return cmp.Compare(bv, av)
		}
	case "cognitive", "cognitives":
		if !Cognitive {
			return func(a, b *FileJob) int {
				return strings.Compare(a.Filename, b.Filename)
			}
		}
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Cognitive, a.Cognitive)
		}
	case "byte", "bytes":
		return func(a, b *FileJob) int {
			return cmp.Compare(b.Bytes, a.Bytes)
		}
	default:
		return func(a, b *FileJob) int {
			return strings.Compare(a.Filename, b.Filename)
		}
	}
}

func jobsToChan(jobs []*FileJob) chan *FileJob {
	ch := make(chan *FileJob, len(jobs))
	for _, j := range jobs {
		ch <- j
	}
	close(ch)
	return ch
}
