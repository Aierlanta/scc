// SPDX-License-Identifier: MIT

package processor

import (
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// spillRecord is the on-disk form of a processed FileJob. Only the fields needed
// by formatters are kept so Content / Callback / Hash are never persisted.
type spillRecord struct {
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
}

func stripHeavyFields(job *FileJob) {
	job.Content = nil
	job.ContentByteType = nil
	job.ComplexityLine = nil
	job.CognitiveLine = nil
	job.PossibleLanguages = nil
	job.Hash = nil
	job.Callback = nil
	job.LineLength = nil
	job.EndPoint = 0
	job.ClassifyContent = false
	job.TrackComplexityLines = false
}

func fileJobToSpillRecord(job *FileJob) spillRecord {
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
	}
}

func (r spillRecord) toFileJob() *FileJob {
	return &FileJob{
		Language:           r.Language,
		Filename:           r.Filename,
		Extension:          r.Extension,
		Location:           r.Location,
		Symlocation:        r.Symlocation,
		Bytes:              r.Bytes,
		Lines:              r.Lines,
		Code:               r.Code,
		Comment:            r.Comment,
		Blank:              r.Blank,
		Complexity:         r.Complexity,
		Cognitive:          r.Cognitive,
		WeightedComplexity: r.WeightedComplexity,
		Binary:             r.Binary,
		Minified:           r.Minified,
		Generated:          r.Generated,
		Uloc:               r.Uloc,
	}
}

// boundedMemoryStore keeps at most maxInMemory FileJob records in RAM and spills
// the rest to BoundedMemoryDir as gob streams. Spill files are left in place
// until process exit.
type boundedMemoryStore struct {
	dir          string
	maxInMemory  int
	inMemory     []*FileJob
	spillPaths   []string
	spills       int
	peakInMemory int
	spillSeq     int
}

func newBoundedMemoryStore(dir string, maxInMemory int) *boundedMemoryStore {
	return &boundedMemoryStore{
		dir:         dir,
		maxInMemory: maxInMemory,
	}
}

func (s *boundedMemoryStore) add(job *FileJob) error {
	stripHeavyFields(job)
	// Spill before accepting another record whenever keeping it would exceed the cap.
	if len(s.inMemory) >= s.maxInMemory {
		if err := s.spillInMemory(); err != nil {
			return err
		}
	}
	s.inMemory = append(s.inMemory, job)
	if len(s.inMemory) > s.peakInMemory {
		s.peakInMemory = len(s.inMemory)
	}
	return nil
}

func (s *boundedMemoryStore) spillInMemory() error {
	if len(s.inMemory) == 0 {
		return nil
	}
	s.spillSeq++
	f, err := os.CreateTemp(s.dir, fmt.Sprintf("scc-spill-%d-*.gob", s.spillSeq))
	if err != nil {
		return err
	}
	path := f.Name()

	enc := gob.NewEncoder(f)
	for _, job := range s.inMemory {
		if err := enc.Encode(fileJobToSpillRecord(job)); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}

	s.spillPaths = append(s.spillPaths, path)
	s.spills++
	s.inMemory = nil
	return nil
}

// finish flushes any remaining in-memory records once spilling has already
// started, so replay can stream exclusively from disk without holding a leftover
// batch on top of decoded spill records.
func (s *boundedMemoryStore) finish() error {
	if len(s.spillPaths) > 0 && len(s.inMemory) > 0 {
		return s.spillInMemory()
	}
	return nil
}

// collect drains the input channel into the store while enforcing the in-memory cap.
func (s *boundedMemoryStore) collect(input chan *FileJob) error {
	for job := range input {
		if err := s.add(job); err != nil {
			return err
		}
	}
	return s.finish()
}

// replay returns a channel that yields every stored FileJob in collection order.
// At most one decoded record is held by the producer beyond what the channel buffer
// retains; callers should use a small buffer.
func (s *boundedMemoryStore) replay() chan *FileJob {
	out := make(chan *FileJob)
	go func() {
		defer close(out)
		for _, path := range s.spillPaths {
			if err := replaySpillFile(path, out); err != nil {
				printError(err.Error())
				return
			}
		}
		for _, job := range s.inMemory {
			out <- job
		}
	}()
	return out
}

func replaySpillFile(path string, out chan *FileJob) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	dec := gob.NewDecoder(f)
	for {
		var rec spillRecord
		if err := dec.Decode(&rec); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		out <- rec.toFileJob()
	}
}

func setupBoundedMemory() error {
	if !BoundedMemory {
		return nil
	}

	if strings.TrimSpace(BoundedMemoryDir) == "" {
		return fmt.Errorf("--bounded-memory-dir is required when --bounded-memory is enabled")
	}
	if BoundedMemoryMaxInMemoryFiles <= 0 {
		return fmt.Errorf("--bounded-memory-max-in-memory-files must be > 0 when --bounded-memory is enabled")
	}

	if err := os.MkdirAll(BoundedMemoryDir, 0700); err != nil {
		return fmt.Errorf("unable to create bounded-memory directory %s: %w", BoundedMemoryDir, err)
	}

	abs, err := filepath.Abs(BoundedMemoryDir)
	if err != nil {
		return fmt.Errorf("unable to resolve bounded-memory directory %s: %w", BoundedMemoryDir, err)
	}
	boundedMemoryDirAbs = abs

	// Exclude the spill directory name from directory walks when it sits inside
	// a scanned tree (gocodewalker matches on directory base names).
	base := filepath.Base(abs)
	if base != "" && base != "." && base != string(filepath.Separator) {
		found := false
		for _, p := range PathDenyList {
			if p == base {
				found = true
				break
			}
		}
		if !found {
			PathDenyList = append(PathDenyList, base)
		}
	}

	return nil
}

func isUnderBoundedMemoryDir(path string) bool {
	if boundedMemoryDirAbs == "" {
		return false
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	sep := string(filepath.Separator)
	return abs == boundedMemoryDirAbs || strings.HasPrefix(abs, boundedMemoryDirAbs+sep)
}

func emitBoundedMemoryStats(spills, peak int) {
	if !BoundedMemoryStats {
		return
	}
	fmt.Fprintf(os.Stderr, "bounded-memory: spills=%d peak_in_memory_files=%d\n", spills, peak)
}

// csvStreamSortRequested reports whether csv-stream should emit rows in SortBy
// order. The default SortBy value "files" is a language-summary key and does not
// request file-row sorting for csv-stream (matching unbounded streaming order).
func csvStreamSortRequested() bool {
	switch SortBy {
	case "", "files", "file":
		return false
	default:
		return true
	}
}
