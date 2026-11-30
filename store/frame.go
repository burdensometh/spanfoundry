package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync/atomic"
)

const (
	FormatVersion = 1
	MaxFrameBytes = 128 << 20
	headerBytes   = 8
)

var (
	archiveMagic = []byte("SPNFV1\r\n")
	crcTable     = crc32.MakeTable(crc32.Castagnoli)
	errTornFrame = errors.New("incomplete frame")
	// Process-wide counters of frames actually decoded, used by tests to
	// confirm the reported ReadStats reflect real I/O.
	observedFrames atomic.Int64
	observedBytes  atomic.Int64
)

type position struct {
	Segment int
	Offset  int64
	Size    int64
}

func frame(record Record) ([]byte, error) {
	body, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxFrameBytes {
		return nil, errors.New("record exceeds archive frame limit")
	}
	buf := make([]byte, headerBytes+len(body))
	binary.BigEndian.PutUint32(buf, uint32(len(body)))
	binary.BigEndian.PutUint32(buf[4:], crc32.Checksum(body, crcTable))
	copy(buf[headerBytes:], body)
	return buf, nil
}

func readHeader(reader io.ReaderAt, off int64) (uint32, uint32, error) {
	var header [headerBytes]byte
	n, err := reader.ReadAt(header[:], off)
	if errors.Is(err, io.EOF) {
		if n == 0 {
			return 0, 0, io.EOF
		}
		return 0, 0, errTornFrame
	}
	if err != nil {
		return 0, 0, err
	}
	size := binary.BigEndian.Uint32(header[:4])
	if size == 0 || size > MaxFrameBytes {
		return 0, 0, fmt.Errorf("invalid frame size %d", size)
	}
	return size, binary.BigEndian.Uint32(header[4:]), nil
}

func readFrame(reader io.ReaderAt, offset, fileSize int64) (Record, int64, error) {
	length, checksum, err := readHeader(reader, offset)
	if err != nil {
		return Record{}, 0, err
	}
	size := headerBytes + int64(length)
	if size > fileSize-offset {
		return Record{}, 0, errTornFrame
	}
	data := make([]byte, length)
	if _, err := reader.ReadAt(data, offset+headerBytes); err != nil {
		if errors.Is(err, io.EOF) {
			return Record{}, 0, errTornFrame
		}
		return Record{}, 0, err
	}
	if crc32.Checksum(data, crcTable) != checksum {
		return Record{}, 0, errors.New("v1 frame checksum mismatch")
	}
	var record Record
	if err := json.Unmarshal(data, &record); err != nil {
		return Record{}, 0, fmt.Errorf("decode v1 record: %w", err)
	}
	observedFrames.Add(1)
	observedBytes.Add(size)
	return record, size, nil
}

func checkMagic(file *os.File) error {
	header := make([]byte, len(archiveMagic))
	if _, err := file.ReadAt(header, 0); err != nil {
		return err
	}
	if !bytes.Equal(header, archiveMagic) {
		return errors.New("unrecognized archive version")
	}
	return nil
}
