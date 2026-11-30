package store

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const DefaultSegmentBytes = 8 << 20

var (
	ErrClosed           = errors.New("archive is closed")
	ErrReadOnly         = errors.New("archive opened read-only")
	ErrNotFound         = errors.New("record not found")
	ErrAlreadyCommitted = errors.New("transaction committed before response was interrupted")
	ErrIndeterminate    = errors.New("archive requires reopening after failed rollback")
)

type Stage string

const (
	BeforeAppend Stage = "before-append"
	BeforeSync   Stage = "before-sync"
	AfterSync    Stage = "after-sync"
)

func ValidStage(stage Stage) bool {
	return stage == BeforeAppend || stage == BeforeSync || stage == AfterSync
}

type Event struct {
	Stage      Stage
	Kind       Kind
	Generation uint64
}

// A Fault can return a deterministic I/O error at a durability boundary.
// It must not call the archive while the transaction holds its writer lock.
type Fault func(Event) error

type Options struct {
	SegmentBytes int64
	ReadOnly     bool
	Now          func() time.Time
	Fault        Fault
}

type segment struct {
	file *os.File
	size int64
}

type Archive struct {
	mu       sync.RWMutex
	dir      string
	lock     *os.File
	segments []*segment
	opts     Options
	index    state
	closed   bool
	poison   error
}

func Open(dir string, opts Options) (*Archive, error) {
	if dir == "" {
		return nil, errors.New("archive directory required")
	}
	if opts.SegmentBytes == 0 {
		opts.SegmentBytes = DefaultSegmentBytes
	}
	if opts.SegmentBytes < int64(len(archiveMagic)+headerBytes+1) {
		return nil, errors.New("segment bound too small")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if !opts.ReadOnly {
		if err := os.MkdirAll(dir, 0750); err != nil {
			return nil, err
		}
	}

	lock, err := takeLock(dir, opts.ReadOnly)
	if err != nil {
		return nil, err
	}
	a := &Archive{dir: dir, lock: lock, opts: opts, index: newState()}
	if err := a.load(); err != nil {
		_ = a.release()
		return nil, err
	}
	if !opts.ReadOnly && a.index.pending > 0 {
		if err := a.migrateLegacyDecisions(); err != nil {
			_ = a.release()
			return nil, err
		}
	}
	return a, nil
}

// migrateLegacyDecisions lifts every keep-only v1 decision still present in the
// archive into the explanatory format with a single atomic frame. The frame is
// self-contained: replaying it against the archive reconstructs exactly the
// decisions a completed migration would, so a reopen after an interruption at
// any stage converges on the same readable decisions and export eligibility.
func (a *Archive) migrateLegacyDecisions() error {
	migration := Migration{Format: DecisionFormat, Through: a.index.generation}
	for id, refs := range a.index.traces {
		for _, ref := range refs {
			if !ref.legacy {
				continue
			}
			migration.Decisions = append(migration.Decisions, MigrationEntry{
				TraceID: id, Generation: ref.generation, Decision: ref.decision,
			})
		}
	}
	if len(migration.Decisions) == 0 {
		return nil
	}
	slices.SortFunc(migration.Decisions, func(x, y MigrationEntry) int {
		if byGeneration := cmp.Compare(x.Generation, y.Generation); byGeneration != 0 {
			return byGeneration
		}
		return cmp.Compare(x.TraceID, y.TraceID)
	})
	record := a.newRecord(MigrationRecord)
	record.Migration = &migration
	if err := a.append(record, nil); err != nil && !errors.Is(err, ErrAlreadyCommitted) {
		return err
	}
	return nil
}

func takeLock(dir string, readOnly bool) (*os.File, error) {
	flags, mode := os.O_RDWR|os.O_CREATE, syscall.LOCK_EX
	if readOnly {
		flags, mode = os.O_RDONLY, syscall.LOCK_SH
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), flags, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), mode|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("archive already in use: %w", err)
	}
	return lock, nil
}

func segmentName(number int) string {
	return fmt.Sprintf("segment-%08d.v1", number)
}

func findSegments(entries []fs.DirEntry) ([]string, error) {
	names := make([]string, 0)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "segment-") || !strings.HasSuffix(name, ".v1") {
			continue
		}
		number := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), ".v1")
		n, err := strconv.Atoi(number)
		if err != nil || n > 99999999 || n < 1 || segmentName(n) != name || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("invalid segment %s", name)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	for i, name := range names {
		if name != segmentName(i+1) {
			return nil, fmt.Errorf("archive is missing %s", segmentName(i+1))
		}
	}
	return names, nil
}

func (a *Archive) load() error {
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		return err
	}
	names, err := findSegments(entries)
	if err != nil {
		return err
	}
	for i, name := range names {
		flags := os.O_RDONLY
		if !a.opts.ReadOnly && i == len(names)-1 {
			flags = os.O_RDWR
		}
		file, err := os.OpenFile(filepath.Join(a.dir, name), flags, 0)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err != nil {
			_ = file.Close()
			return err
		}
		part := &segment{file: file, size: info.Size()}
		a.segments = append(a.segments, part)
		if err := a.scan(part, i, i == len(names)-1); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func (a *Archive) scan(part *segment, index int, last bool) error {
	if err := checkMagic(part.file); err != nil {
		return fmt.Errorf("file header: %w", err)
	}
	for offset := int64(len(archiveMagic)); offset < part.size; {
		record, bytes, err := readFrame(part.file, offset, part.size)
		if errors.Is(err, errTornFrame) && last && !a.opts.ReadOnly {
			return truncateSync(part, offset)
		}
		if err != nil {
			return fmt.Errorf("offset %d: %w", offset, err)
		}
		pos := position{Segment: index, Offset: offset, Size: bytes}
		if err := a.index.validate(record, true); err != nil {
			return fmt.Errorf("offset %d: %w", offset, err)
		}
		a.index.apply(record, pos, nil)
		offset += bytes
	}
	return nil
}

func truncateSync(part *segment, offset int64) error {
	if err := part.file.Truncate(offset); err != nil {
		return err
	}
	part.size = offset
	return part.file.Sync()
}

func newSegment(dir string, number int) (*segment, error) {
	// Rename a completely initialized header into the sequence. A crash
	// cannot leave a visible segment bearing half of its magic bytes.
	temp, err := os.CreateTemp(dir, ".initializing-")
	if err != nil {
		return nil, err
	}
	visible := filepath.Join(dir, segmentName(number))
	failed := func(problem error) (*segment, error) {
		_ = temp.Close()
		_ = os.Remove(temp.Name())
		return nil, problem
	}
	if _, err := temp.Write(archiveMagic); err != nil {
		return failed(err)
	}
	if err := temp.Sync(); err != nil {
		return failed(err)
	}
	if err := os.Rename(temp.Name(), visible); err != nil {
		return failed(err)
	}
	parent, err := os.Open(dir)
	if err != nil {
		return failed(err)
	}
	err = parent.Sync()
	_ = parent.Close()
	if err != nil {
		return failed(err)
	}
	return &segment{file: temp, size: int64(len(archiveMagic))}, nil
}

func (a *Archive) writable() error {
	if a.closed {
		return ErrClosed
	}
	if a.opts.ReadOnly {
		return ErrReadOnly
	}
	if a.poison != nil {
		return errors.Join(ErrIndeterminate, a.poison)
	}
	if a.index.generation == math.MaxUint64 {
		return errors.New("archive generation exhausted")
	}
	return nil
}

func (a *Archive) newRecord(kind Kind) Record {
	return Record{Kind: kind, Generation: a.index.generation + 1, CommittedAt: a.opts.Now().UnixNano()}
}

func (a *Archive) fire(stage Stage, r Record) error {
	if a.opts.Fault == nil {
		return nil
	}
	return a.opts.Fault(Event{Stage: stage, Kind: r.Kind, Generation: r.Generation})
}

func (a *Archive) append(record Record, decisions map[string]sampleDecision) error {
	if err := a.index.validate(record, false); err != nil {
		return err
	}
	data, err := frame(record)
	if err != nil {
		return err
	}
	if err := a.fire(BeforeAppend, record); err != nil {
		return err
	}

	index := len(a.segments) - 1
	if index < 0 || (a.segments[index].size > int64(len(archiveMagic)) &&
		a.segments[index].size+int64(len(data)) > a.opts.SegmentBytes) {
		if len(a.segments) == 99999999 {
			return errors.New("archive segment sequence exhausted")
		}
		part, err := newSegment(a.dir, len(a.segments)+1)
		if err != nil {
			a.poison = err
			return err
		}
		a.segments = append(a.segments, part)
		index++
	}
	part := a.segments[index]
	offset := part.size
	n, err := part.file.WriteAt(data, offset)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = a.fire(BeforeSync, record)
	}
	if err == nil {
		err = part.file.Sync()
	}
	if err != nil {
		if rollback := truncateSync(part, offset); rollback != nil {
			a.poison = rollback
			return errors.Join(err, ErrIndeterminate, rollback)
		}
		return err
	}

	part.size += int64(n)
	a.index.apply(record, position{Segment: index, Offset: offset, Size: int64(n)}, decisions)
	if err := a.fire(AfterSync, record); err != nil {
		return errors.Join(ErrAlreadyCommitted, err)
	}
	return nil
}

func (a *Archive) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	return a.release()
}

func (a *Archive) release() error {
	var result error
	for _, part := range a.segments {
		result = errors.Join(result, part.file.Close())
	}
	result = errors.Join(result, a.lock.Close())
	return result
}
