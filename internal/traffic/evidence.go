package traffic

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"
)

type SimulatorEvidence struct {
	UID         types.UID
	Restarts    int32
	Completions []string
}

func VerifySimulatorEvidence(before, after map[string]SimulatorEvidence, pool, requestID string) error {
	for name, previous := range before {
		current, ok := after[name]
		if !ok || previous.UID != current.UID || previous.Restarts != current.Restarts {
			return fmt.Errorf("simulator %s changed identity or restarted during the probe", name)
		}
		want := 0
		if name == pool {
			want = 1
		}
		delta := len(current.Completions) - len(previous.Completions)
		if delta != want {
			return fmt.Errorf("simulator %s completed %d new requests, want %d", name, delta, want)
		}
		if want == 1 && (requestID == "" || !strings.Contains(current.Completions[len(current.Completions)-1], requestID)) {
			return fmt.Errorf("simulator %s completion does not match response request ID %q", name, requestID)
		}
	}
	return nil
}
