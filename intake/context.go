package intake

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"spanfoundry/assemble"
)

const Traceparent = "Traceparent"

type TraceContext struct {
	TraceID string
	SpanID  string
	Flags   byte
}

func ParseTraceparent(raw string) (TraceContext, error) {
	parts := strings.Split(raw, "-")
	if len(parts) != 4 || parts[0] != "00" ||
		!assemble.ValidID(parts[1], 16) || !assemble.ValidID(parts[2], 8) ||
		len(parts[3]) != 2 || strings.ToLower(parts[3]) != parts[3] {
		return TraceContext{}, errors.New("invalid version 00 traceparent")
	}
	flags, err := strconv.ParseUint(parts[3], 16, 8)
	if err != nil {
		return TraceContext{}, fmt.Errorf("invalid trace flags: %w", err)
	}
	return TraceContext{TraceID: parts[1], SpanID: parts[2], Flags: byte(flags)}, nil
}

func (c TraceContext) Traceparent() string {
	return fmt.Sprintf("00-%s-%s-%02x", c.TraceID, c.SpanID, c.Flags)
}

func NewRoot() (TraceContext, error) {
	traceID, err := identifier(16)
	if err != nil {
		return TraceContext{}, err
	}
	spanID, err := identifier(8)
	if err != nil {
		return TraceContext{}, err
	}
	return TraceContext{TraceID: traceID, SpanID: spanID, Flags: 1}, nil
}

func (c TraceContext) Child() (TraceContext, error) {
	if !assemble.ValidID(c.TraceID, 16) || !assemble.ValidID(c.SpanID, 8) {
		return TraceContext{}, errors.New("cannot derive child from invalid trace context")
	}
	spanID, err := identifier(8)
	if err != nil {
		return TraceContext{}, err
	}
	return TraceContext{TraceID: c.TraceID, SpanID: spanID, Flags: c.Flags}, nil
}

func identifier(size int) (string, error) {
	buf := make([]byte, size)
	for range 4 {
		if _, err := io.ReadFull(rand.Reader, buf); err != nil {
			return "", err
		}
		value := hex.EncodeToString(buf)
		if assemble.ValidID(value, size) {
			return value, nil
		}
	}
	return "", errors.New("could not generate a nonzero trace identifier")
}
