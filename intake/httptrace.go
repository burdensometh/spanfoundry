package intake

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"spanfoundry/assemble"
)

type HTTPTraceConfig struct {
	Service   string
	Source    string
	Clock     string
	Now       func() time.Time
	Operation func(*http.Request) string
	Observe   func(assemble.Span)
}

type requestTraceKey struct{}

func RequestTrace(ctx context.Context) (TraceContext, bool) {
	trace, ok := ctx.Value(requestTraceKey{}).(TraceContext)
	return trace, ok
}

// WithHTTPTrace records completed server operations. The observation callback
// runs synchronously and must be safe for concurrent requests. Calls without
// usable incoming propagation start a new trace.
func WithHTTPTrace(handler http.Handler, cfg HTTPTraceConfig) (http.Handler, error) {
	if handler == nil || cfg.Observe == nil || !assemble.ValidLabel(cfg.Service) ||
		!assemble.ValidLabel(cfg.Source) || !assemble.ValidLabel(cfg.Clock) {
		return nil, errors.New("HTTP tracing requires valid service, source, clock and callback")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Operation == nil {
		cfg.Operation = func(r *http.Request) string { return r.Method }
	}

	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		trace, parent, err := startHTTPTrace(req)
		if err != nil {
			handler.ServeHTTP(w, req)
			return
		}
		request := req.WithContext(context.WithValue(req.Context(), requestTraceKey{}, trace))
		wrapped := &statusWriter{ResponseWriter: w}
		wrapped.Header().Set(Traceparent, trace.Traceparent())
		now := cfg.Now()
		operation := cfg.Operation(request)
		if operation == "" || len(operation) > assemble.MaxNameBytes {
			operation = req.Method
		}
		completed := false
		defer func() {
			observed := cfg.Now()
			if observed.Before(now) {
				observed = now
			}
			span := assemble.Span{
				TraceID: trace.TraceID, ID: trace.SpanID, ParentID: &parent,
				Service: cfg.Service, Source: cfg.Source, Clock: cfg.Clock, Name: operation,
				Start: now.UnixNano(), End: observed.UnixNano(), Status: assemble.OK,
			}
			if !completed {
				span.Status = assemble.Error
			} else {
				code := wrapped.final()
				span.Attributes = map[string]string{"http.response.status_code": strconv.Itoa(code)}
				if code >= 500 {
					span.Status = assemble.Error
				}
			}
			if span.Validate() == nil {
				cfg.Observe(span)
			}
		}()
		handler.ServeHTTP(wrapped, request)
		completed = true
	}), nil
}

func startHTTPTrace(req *http.Request) (TraceContext, string, error) {
	values := req.Header.Values(Traceparent)
	if len(values) == 1 {
		parent, err := ParseTraceparent(values[0])
		if err == nil {
			child, err := parent.Child()
			return child, parent.SpanID, err
		}
	}
	root, err := NewRoot()
	return root, "", err
}

// Propagate uses the current server span as the downstream causal parent.
func Propagate(outbound *http.Request, caller context.Context) bool {
	trace, ok := RequestTrace(caller)
	if ok {
		outbound.Header.Set(Traceparent, trace.Traceparent())
	}
	return ok
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusWriter) WriteHeader(code int) {
	if code >= 200 && w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(data)
}

func (w *statusWriter) FlushError() error {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *statusWriter) final() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}
