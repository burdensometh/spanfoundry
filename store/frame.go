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
)

const (
	// FormatV1 is the original archive format. It recorded root evidence
	// only implicitly through the presence of the parent field in each
	// span's JSON. FormatV2 stores that evidence explicitly on every
	// revision. FormatVersion is the version this binary writes.
	FormatV1      = 1
	FormatV2      = 2
	FormatVersion = FormatV2
	MaxFrameBytes = 128 << 20
	headerBytes   = 8
)

var (
	archiveMagicV1 = []byte("SPNFV1\r\n")
	archiveMagicV2 = []byte("SPNFV2\r\n")
	crcTable       = crc32.MakeTable(crc32.Castagnoli)
	errTornFrame   = errors.New("incomplete frame")
)

func magicFor(format int) []byte {
	if format == FormatV1 {
		return archiveMagicV1
	}
	return archiveMagicV2
}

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
		return Record{}, 0, errors.New("archive frame checksum mismatch")
	}
	var record Record
	if err := json.Unmarshal(data, &record); err != nil {
		return Record{}, 0, fmt.Errorf("decode archive record: %w", err)
	}
	return record, size, nil
}

func checkMagic(file *os.File, format int) error {
	magic := magicFor(format)
	header := make([]byte, len(magic))
	if _, err := file.ReadAt(header, 0); err != nil {
		return err
	}
	if !bytes.Equal(header, magic) {
		return fmt.Errorf("unrecognized archive version, want v%d", format)
	}
	return nil
}
