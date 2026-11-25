package intake

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"

	"spanfoundry/assemble"
)

func encodeOTLP(batch Batch) ([]byte, error) {
	type resourceKey struct {
		service string
		clock   string
	}
	result := envelope{ResourceSpans: make([]resourceSpans, 0)}
	var previous resourceKey
	// Coalesce consecutive resource runs. Crossing a resource boundary
	// must preserve batch order because v1 fingerprints are order-sensitive.
	for _, span := range batch.Spans {
		key := resourceKey{service: span.Service, clock: span.Clock}
		if len(result.ResourceSpans) == 0 || key != previous {
			service, clock := span.Service, span.Clock
			rs := resourceSpans{
				Resource: resource{Attributes: []attribute{
					{Key: "service.name", Value: scalar{String: &service}},
					{Key: "spanfoundry.clock", Value: scalar{String: &clock}},
				}},
				ScopeSpans: []scopeSpans{{Scope: scope{Name: "spanfoundry"}}},
			}
			result.ResourceSpans = append(result.ResourceSpans, rs)
			previous = key
		}
		last := &result.ResourceSpans[len(result.ResourceSpans)-1].ScopeSpans[0]
		last.Spans = append(last.Spans, encodeSpan(span))
	}
	return json.Marshal(result)
}

func encodeSpan(span assemble.Span) wireSpan {
	wire := wireSpan{
		TraceID: span.TraceID, ID: span.ID, ParentID: span.ParentID, Name: span.Name,
		Start: strconv.FormatInt(span.Start, 10), End: strconv.FormatInt(span.End, 10),
	}
	switch span.Status {
	case assemble.OK:
		wire.Status = &wireStatus{Code: json.RawMessage("1")}
	case assemble.Error:
		wire.Status = &wireStatus{Code: json.RawMessage("2")}
	}
	for _, key := range slices.Sorted(maps.Keys(span.Attributes)) {
		value := span.Attributes[key]
		wire.Attributes = append(wire.Attributes, attribute{Key: key, Value: scalar{String: &value}})
	}
	return wire
}
