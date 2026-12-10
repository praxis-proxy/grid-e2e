package grid

import (
	"encoding/json"
	"testing"
)

func TestGridLlmdOverlayContract(t *testing.T) {
	t.Parallel()
	// Wire-format example from the operator-produced routing-overlay.json.
	const document = `{"revision":{"value":"abc123"},"overlay":{"candidates":[{"cluster":"pool-a","rank":0},{"cluster":"pool-b","rank":1}]}}`
	var overlay RankedOverlay
	if err := json.Unmarshal([]byte(document), &overlay); err != nil {
		t.Fatal(err)
	}
	if overlay.Revision.Value != "abc123" || len(overlay.Overlay.Candidates) != 2 || TopPool(overlay) != "pool-a" {
		t.Fatalf("overlay contract decoded incorrectly: %+v", overlay)
	}
}
