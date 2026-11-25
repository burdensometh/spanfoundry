package intake

import (
	"fmt"
	"mime"
	"net/http"
)

// JSONContent accepts a missing Content-Type for command-line testing tools.
func JSONContent(request *http.Request) error {
	raw := request.Header.Get("Content-Type")
	if raw == "" {
		return nil
	}
	kind, _, err := mime.ParseMediaType(raw)
	if err != nil || kind != "application/json" {
		return fmt.Errorf("expected Content-Type application/json")
	}
	return nil
}
