package intake

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"spanfoundry/assemble"
)

const (
	MaxBatchSpans = 4096
	MaxBodyBytes  = 16 << 20
)

type Batch struct {
	Source   string          `json:"source"`
	Sequence uint64          `json:"sequence"`
	Spans    []assemble.Span `json:"spans"`
}

type Receipt struct {
	Source     string `json:"source"`
	Sequence   uint64 `json:"sequence"`
	Generation uint64 `json:"generation"`
	Accepted   int    `json:"accepted"`
	Repeated   int    `json:"repeated"`
}

type SourceProgress struct {
	Source  string `json:"source"`
	Highest uint64 `json:"highestSequence"`
	Batches uint64 `json:"batches"`
}

func (b Batch) Validate() error {
	if !assemble.ValidLabel(b.Source) || b.Sequence == 0 || len(b.Spans) > MaxBatchSpans {
		return errors.New("invalid batch source, sequence or span count")
	}
	for i, span := range b.Spans {
		if span.Source != b.Source {
			return fmt.Errorf("span %d does not belong to source %s", i, b.Source)
		}
		if err := span.Validate(); err != nil {
			return fmt.Errorf("span %d: %w", i, err)
		}
	}
	return nil
}

func (b Batch) Clone() Batch {
	result := b
	result.Spans = make([]assemble.Span, 0, len(b.Spans))
	for _, span := range b.Spans {
		result.Spans = append(result.Spans, span.Clone())
	}
	return result
}

func (b Batch) Fingerprint() (string, error) {
	hash := sha256.New()
	// Length prefixes keep adjacent fields unambiguous.
	write := func(value []byte) {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write(value)
	}
	write([]byte(b.Source))
	write([]byte(strconv.FormatUint(b.Sequence, 10)))
	for _, span := range b.Spans {
		data, err := span.JSON()
		if err != nil {
			return "", err
		}
		write(data)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func DecodeJSON(r io.Reader, dst any) error {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple JSON values in request")
		}
		return err
	}
	return nil
}

func DecodeNative(r io.Reader) (Batch, error) {
	var batch Batch
	if err := DecodeJSON(r, &batch); err != nil {
		return Batch{}, err
	}
	return batch, batch.Validate()
}
