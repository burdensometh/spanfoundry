package store

import (
	"encoding/json"
	"strings"
	"testing"

	"spanfoundry/sample"
)

// TestStoredTraceWireShapes pins both accepted representations: the legacy v1
// keep-only frame and the explanatory decision frame.
func TestStoredTraceWireShapes(t *testing.T) {
	legacy := []byte(`{"revision":{"traceId":"00000000000000000000000000000001","generation":1,"state":"complete","members":[]},"keep":true}`)
	var decoded StoredTrace
	if err := json.Unmarshal(legacy, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Legacy() || !decoded.Keep || decoded.Decision.Keep != true ||
		decoded.Decision.PolicyVersion != 0 || decoded.Decision.Rationale != sample.UnknownRationale {
		t.Fatalf("legacy decode: %+v", decoded)
	}
	// A trace assembled the way the original v1 writer did (keep only, no
	// decision) writes a keep-only frame.
	original := StoredTrace{Revision: decoded.Revision, Keep: true}
	body, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `"decision"`) {
		t.Fatalf("keep-only trace unexpectedly carried a decision: %s", body)
	}

	explanatory := StoredTrace{
		Revision: decoded.Revision,
		Keep:     false,
		Decision: sample.Decision{Keep: false, PolicyVersion: 3, Rationale: "rule:errors"},
	}
	body, err = json.Marshal(explanatory)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"rationale":"rule:errors"`) ||
		!strings.Contains(string(body), `"policyVersion":3`) {
		t.Fatalf("explanatory trace lost its decision: %s", body)
	}
	var back StoredTrace
	if err := json.Unmarshal(body, &back); err != nil {
		t.Fatal(err)
	}
	if back.Legacy() || back.Decision != explanatory.Decision {
		t.Fatalf("explanatory round trip: %+v", back)
	}
	if err := json.Unmarshal([]byte(`{"revision":{},"keep":true,"decision":{"keep":false,"rationale":"default-rate"}}`), &back); err == nil {
		t.Fatal("keep/decision disagreement was accepted")
	}
}
