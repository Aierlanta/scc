// SPDX-License-Identifier: MIT

package processor

import (
	"cmp"
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
)

// spillableFileJob is the on-disk form of a FileJob. Large/transient fields
// used only during counting are omitted so spill files stay small.
type spillableFileJob struct {
	Language           string
	Filename           string
	Extension          string
	Location           string
	Symlocation        string
	Bytes              int64
	Lines              int64
	Code               int64
	Comment            int64
	Blank              int64
	Complexity         int64
	Cognitive          int64
	WeightedComplexity float64
	Binary             bool
	Minified           bool
	Generated          bool
	Uloc               int
	LineLength         []int
}

func toSpillable(job *FileJob) spillableFileJob {
	return spillableFileJob{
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
		LineLength:         job.LineLength,
	}
}

func fromSpillable(s spillableFileJob) *FileJob {
	return &FileJob{
		Language:           s.Language,
		Filename:           s.Filename,
		Extension:          s.Extension,
		Location:           s.Location,
		Symlocation:        s.Symlocation,
		Bytes:              s.Bytes,
		Lines:              s.Lines,
		Code:               s.Code,
		Comment:            s.Comment,
		Blank:              s.Blank,
		Complexity:         s.Complexity,
		Cognitive:          s.Cognitive,
		WeightedComplexity: s.WeightedComplexity,
		Binary:             s.Binary,
		Minified:           s.Minified,
		Generated:          s.Generated,
		Uloc:               s.Uloc,
		LineLength:         s.LineLength,
	}
}

// boundedFileStore keeps at most max FileJob records in memory, spilling the
// oldest records to BoundedMemoryDir whenever the cap would otherwise be exceeded.
type boundedFileStore struct {
	dir    string
	max    int
	mem    []*FileJob
	spills []string
	spillN int64
	peak   int64
	seq    int64
}

func newBoundedFileStore(dir string, max int) *boundedFileStore {
	return &boundedFileStore{
		dir: dir,
		max: max,
		mem: make([]*FileJob, 0, max),
	}
}

func (s *boundedFileStore) Add(job *FileJob) error {
	// Release content early; formatters only need the counted fields.
	job.Content = nil
	job.ContentByteType = nil
	job.ComplexityLine = nil
	job.CognitiveLine = nil
	job.Callback = nil
	job.Hash = nil

	if len(s.mem) >= s.max {
		if err := s.spillOne(s.mem[0]); err != nil {
			return err
		}
		s.mem[0] = nil
		s.mem = s.mem[1:]
	}
	s.mem = append(s.mem, job)
	if n := int64(len(s.mem)); n > s.peak {
		s.peak = n
	}
	return nil
}

func (s *boundedFileStore) spillOne(job *FileJob) error {
	seq := atomic.AddInt64(&s.seq, 1)
	path := filepath.Join(s.dir, fmt.Sprintf("scc-spill-%06d.gob", seq))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	enc := gob.NewEncoder(f)
	err = enc.Encode(toSpillable(job))
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return fmt.Errorf("bounded-memory spill file %s is empty", path)
	}
	s.spills = append(s.spills, path)
	s.spillN++
	return nil
}

func (s *boundedFileStore) Spills() int64 {
	return s.spillN
}

func (s *boundedFileStore) Peak() int64 {
	return s.peak
}

// flushMemToDisk spills every remaining in-memory record so iteration/sorting
// can stream from disk without retaining the memory window alongside reloads.
func (s *boundedFileStore) flushMemToDisk() error {
	for _, job := range s.mem {
		if err := s.spillOne(job); err != nil {
			return err
		}
	}
	s.mem = nil
	return nil
}

// prepareForReplay flushes the in-memory window once any spill has occurred, so
// replay never keeps spilled reloads on top of the memory window (which would
// exceed max). When nothing was spilled, all records already fit in memory.
func (s *boundedFileStore) prepareForReplay() error {
	if len(s.spills) == 0 {
		return nil
	}
	return s.flushMemToDisk()
}

func (s *boundedFileStore) loadSpill(path string) (*FileJob, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var sp spillableFileJob
	if err := gob.NewDecoder(f).Decode(&sp); err != nil {
		return nil, err
	}
	return fromSpillable(sp), nil
}

// Iterate yields file jobs in arrival order.
func (s *boundedFileStore) Iterate(fn func(*FileJob) error) error {
	for _, path := range s.spills {
		job, err := s.loadSpill(path)
		if err != nil {
			return err
		}
		if err := fn(job); err != nil {
			return err
		}
	}
	for _, job := range s.mem {
		if err := fn(job); err != nil {
			return err
		}
	}
	return nil
}

func (s *boundedFileStore) channel() (chan *FileJob, <-chan error) {
	buf := 1
	if len(s.spills) == 0 {
		// Everything fits in mem; allow the channel to hold the batch for the
		// existing formatters without exceeding max (mem holds the records).
		buf = max(1, len(s.mem))
	}
	out := make(chan *FileJob, buf)
	errCh := make(chan error, 1)
	go func() {
		defer close(out)
		err := s.Iterate(func(job *FileJob) error {
			out <- job
			return nil
		})
		if err != nil {
			errCh <- err
		}
		close(errCh)
	}()
	return out, errCh
}

// sortedChannel yields jobs in SortBy order. When all records already fit in
// memory they are sorted in place; otherwise remaining memory records are
// spilled and an external sort streams one job at a time from disk.
func (s *boundedFileStore) sortedChannel() (chan *FileJob, <-chan error) {
	errCh := make(chan error, 1)
	out := make(chan *FileJob, 1)

	go func() {
		defer close(out)
		defer close(errCh)

		if len(s.spills) == 0 {
			sorted := append([]*FileJob(nil), s.mem...)
			sortFileJobsForCSVStream(sorted)
			for _, job := range sorted {
				out <- job
			}
			return
		}

		if err := s.flushMemToDisk(); err != nil {
			errCh <- err
			return
		}

		type keyed struct {
			path string
			key  spillableFileJob
		}
		entries := make([]keyed, 0, len(s.spills))
		for _, path := range s.spills {
			job, err := s.loadSpill(path)
			if err != nil {
				errCh <- err
				return
			}
			entries = append(entries, keyed{path: path, key: toSpillable(job)})
		}

		slices.SortFunc(entries, func(a, b keyed) int {
			return compareSpillable(a.key, b.key, SortBy)
		})

		for _, e := range entries {
			job, err := s.loadSpill(e.path)
			if err != nil {
				errCh <- err
				return
			}
			out <- job
		}
	}()
	return out, errCh
}

func compareSpillable(a, b spillableFileJob, sortBy string) int {
	switch strings.ToLower(sortBy) {
	case "name", "names":
		return strings.Compare(a.Filename, b.Filename)
	case "language", "languages", "lang", "langs":
		if order := strings.Compare(a.Language, b.Language); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "line", "lines":
		if order := cmp.Compare(b.Lines, a.Lines); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "blank", "blanks":
		if order := cmp.Compare(b.Blank, a.Blank); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "code", "codes":
		if order := cmp.Compare(b.Code, a.Code); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "comment", "comments":
		if order := cmp.Compare(b.Comment, a.Comment); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "complexity", "complexitys", "comp":
		ca := activeComplexity(a.Complexity, a.Cognitive)
		cb := activeComplexity(b.Complexity, b.Cognitive)
		if order := cmp.Compare(cb, ca); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "cognitive", "cognitives", "cog":
		if order := cmp.Compare(b.Cognitive, a.Cognitive); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	case "byte", "bytes":
		if order := cmp.Compare(b.Bytes, a.Bytes); order != 0 {
			return order
		}
		return strings.Compare(a.Filename, b.Filename)
	default:
		// Matches getCSVFilesSortFunc default (filename) and the CLI default
		// --sort=files for per-file CSV rows.
		return strings.Compare(a.Filename, b.Filename)
	}
}

func sortFileJobsForCSVStream(jobs []*FileJob) {
	slices.SortFunc(jobs, func(a, b *FileJob) int {
		return compareSpillable(toSpillable(a), toSpillable(b), SortBy)
	})
}

func emitBoundedMemoryStats(spills, peak int64) {
	if !BoundedMemoryStats {
		return
	}
	fmt.Fprintf(os.Stderr, "bounded-memory: spills=%d peak_in_memory_files=%d\n", spills, peak)
}
