package traffic

import (
	"testing"
)

func TestSimulatorEvidenceRejectsFalseReceipts(t *testing.T) {
	t.Parallel()
	before := map[string]SimulatorEvidence{"pool-a": {UID: "a"}, "pool-b": {UID: "b"}}
	for _, test := range []struct {
		name    string
		after   map[string]SimulatorEvidence
		pool    string
		wantErr bool
	}{
		{"attributed completion", map[string]SimulatorEvidence{"pool-a": {UID: "a", Completions: []string{"Finished processing request request-123"}}, "pool-b": {UID: "b"}}, "pool-a", false},
		{"wrong request", map[string]SimulatorEvidence{"pool-a": {UID: "a", Completions: []string{"Finished processing request unrelated"}}, "pool-b": {UID: "b"}}, "pool-a", true},
		{"unexpected peer traffic", map[string]SimulatorEvidence{"pool-a": {UID: "a"}, "pool-b": {UID: "b", Completions: []string{"Finished processing request request-123"}}}, "", true},
		{"restart hides requests", map[string]SimulatorEvidence{"pool-a": {UID: "a", Restarts: 1}, "pool-b": {UID: "b"}}, "", true},
		{"replacement hides requests", map[string]SimulatorEvidence{"pool-a": {UID: "replacement"}, "pool-b": {UID: "b"}}, "", true},
		{"no traffic", before, "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := VerifySimulatorEvidence(before, test.after, test.pool, "request-123")
			if (err != nil) != test.wantErr {
				t.Fatalf("error=%v, want error=%t", err, test.wantErr)
			}
		})
	}
}
