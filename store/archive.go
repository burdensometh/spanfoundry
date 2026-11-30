package store

import (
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
	ErrClosed            = errors.New("archive is closed")
	ErrReadOnly          = errors.New("archive opened read-only")
	ErrNotFound          = errors.New("record not found")
	ErrAlreadyCommitted  = errors.New("transaction committed before response was interrupted")
	ErrIndeterminate     = errors.New("archive requires reopening after failed rollback")
	ErrMigrationRequired = errors.New("archive uses the v1 format and must be migrated to v2 (spanfoundry archive migrate)")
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
	// AllowTornTail lets a read-only open expose the committed prefix of an
	// archive whose last frame is incomplete, instead of failing. Format
	// migration uses it because a crashed v1 writer could leave such a tail
	// behind; the uncommitted frame is ignored exactly the way a writable
	// reopen would have truncated it.
	AllowTornTail bool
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
	format   int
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
	if opts.SegmentBytes < int64(len(archiveMagicV2)+headerBytes+1) {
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
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names, format, err := findSegments(entries)
	if err != nil {
		return nil, err
	}
	if format == FormatV1 && !opts.ReadOnly {
		// A v1 archive is never truncated or appended by this binary. Migrate
		// it to v2 before serving writes from it.
		return nil, ErrMigrationRequired
	}

	lock, err := takeLock(dir, opts.ReadOnly)
	if err != nil {
		return nil, err
	}
	a := &Archive{dir: dir, lock: lock, opts: opts, format: format, index: newState(format)}
	if err := a.load(names); err != nil {
		_ = a.release()
		return nil, err
	}
	return a, nil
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

func segmentName(number int, format int) string {
	return fmt.Sprintf("segment-%08d.v%d", number, format)
}

// findSegments returns the ordered segment names and the archive's format.
// An archive directory holds segments of exactly one format; an empty
// directory defaults to the current format.
func findSegments(entries []fs.DirEntry) ([]string, int, error) {
	names := make([]string, 0)
	format := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "segment-") {
			continue
		}
		version := 0
		for _, candidate := range []int{FormatV1, FormatV2} {
			if strings.HasSuffix(name, fmt.Sprintf(".v%d", candidate)) {
				version = candidate
			}
		}
		if version == 0 {
			continue
		}
		number := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), fmt.Sprintf(".v%d", version))
		n, err := strconv.Atoi(number)
		if err != nil || n > 99999999 || n < 1 || segmentName(n, version) != name || !entry.Type().IsRegular() {
			return nil, 0, fmt.Errorf("invalid segment %s", name)
		}
		if format != 0 && format != version {
			return nil, 0, fmt.Errorf("archive mixes v%d and v%d segments", format, version)
		}
		format = version
		names = append(names, name)
	}
	if format == 0 {
		format = FormatVersion
	}
	slices.Sort(names)
	for i, name := range names {
		if name != segmentName(i+1, format) {
			return nil, 0, fmt.Errorf("archive is missing %s", segmentName(i+1, format))
		}
	}
	return names, format, nil
}

func (a *Archive) load(names []string) error {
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
	if err := checkMagic(part.file, a.format); err != nil {
		return fmt.Errorf("file header: %w", err)
	}
	for offset := int64(len(magicFor(a.format))); offset < part.size; {
		record, bytes, err := readFrame(part.file, offset, part.size)
		if errors.Is(err, errTornFrame) && last {
			if !a.opts.ReadOnly {
				return truncateSync(part, offset)
			}
			if a.opts.AllowTornTail {
				return nil
			}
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
	visible := filepath.Join(dir, segmentName(number, FormatVersion))
	failed := func(problem error) (*segment, error) {
		_ = temp.Close()
		_ = os.Remove(temp.Name())
		return nil, problem
	}
	if _, err := temp.Write(archiveMagicV2); err != nil {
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
	return &segment{file: temp, size: int64(len(archiveMagicV2))}, nil
}

func (a *Archive) writable() error {
	if a.closed {
		return ErrClosed
	}
	if a.opts.ReadOnly {
		return ErrReadOnly
	}
	if a.format == FormatV1 {
		return ErrMigrationRequired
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
	if index < 0 || (a.segments[index].size > int64(len(archiveMagicV2)) &&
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
