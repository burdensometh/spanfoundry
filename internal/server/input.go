package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"spanfoundry/intake"
)

const smallRequest = 256 << 10

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	if err := intake.JSONContent(r); err != nil {
		return err
	}
	return intake.DecodeJSON(http.MaxBytesReader(w, r.Body, smallRequest), dst)
}

func send(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type arguments url.Values

func parseArgs(r *http.Request, allowed ...string) (arguments, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	for key, items := range values {
		recognized := false
		for _, name := range allowed {
			recognized = recognized || key == name
		}
		if !recognized {
			return nil, fmt.Errorf("unknown query parameter %q", key)
		}
		if len(items) != 1 || items[0] == "" {
			return nil, fmt.Errorf("parameter %q requires one nonempty value", key)
		}
	}
	return arguments(values), nil
}

func (a arguments) value(key string) string {
	return url.Values(a).Get(key)
}

func (a arguments) uint(key string, defaultValue uint64) (uint64, error) {
	if raw := a.value(key); raw != "" {
		value, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || value == 0 {
			return 0, fmt.Errorf("%s must be a positive integer", key)
		}
		return value, nil
	}
	return defaultValue, nil
}

func (a arguments) integer(key string) (*int64, error) {
	if raw := a.value(key); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 0 {
			return nil, fmt.Errorf("%s must be a nonnegative integer", key)
		}
		return &value, nil
	}
	return nil, nil
}

func (a arguments) bool(key string) (bool, error) {
	switch a.value(key) {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be true or false", key)
	}
}
