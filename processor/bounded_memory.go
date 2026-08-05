// SPDX-License-Identifier: MIT

package processor

import (
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
)

// serializableFileJob holds the formatter-relevant fields persisted when spilling.
type serializableFileJob struct {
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

type fileRecord struct {
	job  *FileJob // non-nil while retained in memory
	path string   // set once spilled to disk
}

type boundedMemoryStore struct {
	dir         string
	maxInMemory int
	records     []*fileRecord
	inMemory    int
	spills      int
	peak        int
	nextID      int
}

func setupBoundedMemory() error {
	if !BoundedMemory {
		return nil
	}

	if BoundedMemoryDir == "" {
		return fmt.Errorf("--bounded-memory-dir is required when --bounded-memory is enabled")
	}
	if BoundedMemoryMaxInMemoryFiles <= 0 {
		return fmt.Errorf("--bounded-memory-max-in-memory-files is required when --bounded-memory is enabled and must be > 0")
	}

	if err := os.MkdirAll(BoundedMemoryDir, 0o755); err != nil {
		return fmt.Errorf("unable to create bounded-memory directory %s: %w", BoundedMemoryDir, err)
	}

	abs, err := filepath.Abs(BoundedMemoryDir)
	if err != nil {
		return fmt.Errorf("unable to resolve bounded-memory directory %s: %w", BoundedMemoryDir, err)
	}
	BoundedMemoryDir = abs

	// Exclude the spill directory from counting when it falls inside scanned paths.
	PathDenyList = append(PathDenyList, abs, filepath.Base(abs))

	return nil
}

func newBoundedMemoryStore(dir string, maxInMemory int) *boundedMemoryStore {
	return &boundedMemoryStore{
		dir:         dir,
		maxInMemory: maxInMemory,
	}
}

func stripHeavyFields(job *FileJob) {
	job.Content = nil
	job.ContentByteType = nil
	job.ComplexityLine = nil
	job.CognitiveLine = nil
	job.PossibleLanguages = nil
	job.Hash = nil
	job.Callback = nil
	job.EndPoint = 0
	job.ClassifyContent = false
	job.TrackComplexityLines = false
}

func toSerializable(job *FileJob) serializableFileJob {
	return serializableFileJob{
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

func fromSerializable(s serializableFileJob) *FileJob {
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

func (s *boundedMemoryStore) Add(job *FileJob) error {
	stripHeavyFields(job)

	if s.inMemory >= s.maxInMemory {
		if err := s.spillOldest(); err != nil {
			return err
		}
	}

	s.records = append(s.records, &fileRecord{job: job})
	s.inMemory++
	if s.inMemory > s.peak {
		s.peak = s.inMemory
	}
	return nil
}

func (s *boundedMemoryStore) spillOldest() error {
	for _, rec := range s.records {
		if rec.job == nil {
			continue
		}
		if err := s.spillRecord(rec); err != nil {
			return err
		}
		s.spills++
		return nil
	}
	return fmt.Errorf("bounded-memory: no in-memory record available to spill")
}

func (s *boundedMemoryStore) spillRecord(rec *fileRecord) error {
	s.nextID++
	path := filepath.Join(s.dir, fmt.Sprintf("scc-spill-%d.gob", s.nextID))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()

	if err := gob.NewEncoder(f).Encode(toSerializable(rec.job)); err != nil {
		return err
	}

	rec.path = path
	rec.job = nil
	s.inMemory--
	return nil
}

func (s *boundedMemoryStore) load(rec *fileRecord) (*FileJob, error) {
	if rec.job != nil {
		return rec.job, nil
	}

	f, err := os.Open(rec.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var stored serializableFileJob
	if err := gob.NewDecoder(f).Decode(&stored); err != nil {
		return nil, err
	}
	return fromSerializable(stored), nil
}

// Collect drains the input channel into the store while enforcing the in-memory limit.
func (s *boundedMemoryStore) Collect(input chan *FileJob) error {
	for job := range input {
		if err := s.Add(job); err != nil {
			return err
		}
	}
	return nil
}

// OpenChannel replays stored file records in collection order.
func (s *boundedMemoryStore) OpenChannel() chan *FileJob {
	ch := make(chan *FileJob, min(s.maxInMemory, max(1, len(s.records))))
	go func() {
		for _, rec := range s.records {
			job, err := s.load(rec)
			if err != nil {
				printError(fmt.Sprintf("bounded-memory: failed to load spilled file record: %s", err))
				continue
			}
			ch <- job
		}
		close(ch)
	}()
	return ch
}

func (s *boundedMemoryStore) emitStats() {
	if !BoundedMemoryStats {
		return
	}
	_, _ = fmt.Fprintf(os.Stderr, "bounded-memory: spills=%d peak_in_memory_files=%d\n", s.spills, s.peak)
}
