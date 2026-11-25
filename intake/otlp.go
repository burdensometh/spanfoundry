package intake

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"spanfoundry/assemble"
)

// The OTLP JSON intake supports completed spans, scalar attributes and the
// top-level resource/scope envelope. It rejects fields outside this subset.
type envelope struct {
	ResourceSpans []resourceSpans `json:"resourceSpans"`
}

type resourceSpans struct {
	Resource   resource     `json:"resource"`
	ScopeSpans []scopeSpans `json:"scopeSpans"`
	SchemaURL  string       `json:"schemaUrl,omitempty"`
}

type resource struct {
	Attributes []attribute `json:"attributes"`
}

type scopeSpans struct {
	Scope     scope      `json:"scope,omitempty"`
	Spans     []wireSpan `json:"spans"`
	SchemaURL string     `json:"schemaUrl,omitempty"`
}

type scope struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

type wireSpan struct {
	TraceID    string          `json:"traceId"`
	ID         string          `json:"spanId"`
	ParentID   *string         `json:"parentSpanId,omitempty"`
	Name       string          `json:"name"`
	Kind       json.RawMessage `json:"kind,omitempty"`
	Start      string          `json:"startTimeUnixNano"`
	End        string          `json:"endTimeUnixNano"`
	Attributes []attribute     `json:"attributes,omitempty"`
	Status     *wireStatus     `json:"status,omitempty"`
}

type wireStatus struct {
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message,omitempty"`
}

type attribute struct {
	Key   string `json:"key"`
	Value scalar `json:"value"`
}

type scalar struct {
	String *string  `json:"stringValue,omitempty"`
	Int    *string  `json:"intValue,omitempty"`
	Double *float64 `json:"doubleValue,omitempty"`
	Bool   *bool    `json:"boolValue,omitempty"`
}

func DecodeOTLP(r io.Reader, source string, sequence uint64) (Batch, error) {
	var request envelope
	if err := DecodeJSON(r, &request); err != nil {
		return Batch{}, err
	}
	if request.ResourceSpans == nil {
		return Batch{}, errors.New("resourceSpans must be an array")
	}
	result := Batch{Source: source, Sequence: sequence, Spans: make([]assemble.Span, 0)}
	for resourceIndex, rs := range request.ResourceSpans {
		dims, err := attributes(rs.Resource.Attributes)
		if err != nil {
			return Batch{}, fmt.Errorf("resource %d: %w", resourceIndex, err)
		}
		service := dims["service.name"]
		clock := dims["spanfoundry.clock"]
		if clock == "" {
			clock = source
		}
		for scopeIndex, scope := range rs.ScopeSpans {
			for i, wire := range scope.Spans {
				if len(result.Spans) == MaxBatchSpans {
					return Batch{}, errors.New("too many spans")
				}
				span, err := wire.span(source, service, clock)
				if err != nil {
					return Batch{}, fmt.Errorf("resource %d scope %d span %d: %w", resourceIndex, scopeIndex, i, err)
				}
				result.Spans = append(result.Spans, span)
			}
		}
	}
	return result, result.Validate()
}

func (w wireSpan) span(source, service, clock string) (assemble.Span, error) {
	start, err := strconv.ParseInt(w.Start, 10, 64)
	if err != nil || start < 0 {
		return assemble.Span{}, errors.New("invalid startTimeUnixNano")
	}
	end, err := strconv.ParseInt(w.End, 10, 64)
	if err != nil || end < start {
		return assemble.Span{}, errors.New("invalid endTimeUnixNano")
	}
	if err := validateKind(w.Kind); err != nil {
		return assemble.Span{}, err
	}
	attrs, err := attributes(w.Attributes)
	if err != nil {
		return assemble.Span{}, err
	}
	status, err := decodeStatus(w.Status)
	if err != nil {
		return assemble.Span{}, err
	}
	result := assemble.Span{
		TraceID: w.TraceID, ID: w.ID, ParentID: w.ParentID, Service: service, Name: w.Name,
		Clock: clock, Source: source, Start: start, End: end, Status: status, Attributes: attrs,
	}
	return result, result.Validate()
}

func validateKind(raw json.RawMessage) error {
	switch string(raw) {
	case "", "0", "1", "2", "3", "4", "5",
		`"SPAN_KIND_UNSPECIFIED"`, `"SPAN_KIND_INTERNAL"`, `"SPAN_KIND_SERVER"`,
		`"SPAN_KIND_CLIENT"`, `"SPAN_KIND_PRODUCER"`, `"SPAN_KIND_CONSUMER"`:
		return nil
	default:
		return errors.New("unsupported span kind")
	}
}

func decodeStatus(status *wireStatus) (assemble.Status, error) {
	if status == nil || len(bytes.TrimSpace(status.Code)) == 0 {
		return assemble.Unset, nil
	}
	switch string(status.Code) {
	case "0", `"STATUS_CODE_UNSET"`:
		return assemble.Unset, nil
	case "1", `"STATUS_CODE_OK"`:
		return assemble.OK, nil
	case "2", `"STATUS_CODE_ERROR"`:
		return assemble.Error, nil
	default:
		return "", errors.New("unsupported status code")
	}
}

func attributes(list []attribute) (map[string]string, error) {
	if len(list) == 0 {
		return nil, nil
	}
	if len(list) > assemble.MaxAttributes {
		return nil, errors.New("too many attributes")
	}
	result := make(map[string]string, len(list))
	for _, attribute := range list {
		if _, exists := result[attribute.Key]; exists {
			return nil, fmt.Errorf("duplicate attribute %q", attribute.Key)
		}
		value, err := attribute.Value.text()
		if err != nil || !assemble.ValidLabel(attribute.Key) || len(value) > assemble.MaxValueBytes {
			return nil, fmt.Errorf("unsupported attribute %q", attribute.Key)
		}
		result[attribute.Key] = value
	}
	return result, nil
}

func (s scalar) text() (string, error) {
	count := 0
	var value string
	if s.String != nil {
		value = *s.String
		count++
	}
	if s.Int != nil {
		n, err := strconv.ParseInt(*s.Int, 10, 64)
		if err != nil {
			return "", err
		}
		value = strconv.FormatInt(n, 10)
		count++
	}
	if s.Double != nil {
		value = strconv.FormatFloat(*s.Double, 'g', -1, 64)
		count++
	}
	if s.Bool != nil {
		value = strconv.FormatBool(*s.Bool)
		count++
	}
	if count != 1 {
		return "", errors.New("scalar must have one type")
	}
	return value, nil
}
