package traffic

import (
	"testing"
)

func TestLlmdReceiptContract(t *testing.T) {
	t.Parallel()
	valid := Receipt{RequestID: "request-123", ExtProcMarker: "grid-llmd-e2e", BodyDigest: "abc", ExpectedHash: "abc", Pool: "pool-a", StatusCode: 200}
	if err := valid.Verify("pool-a"); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		change func(*Receipt)
	}{
		{"status", func(r *Receipt) { r.StatusCode = 502 }},
		{"pool", func(r *Receipt) { r.Pool = "pool-b" }},
		{"request-id", func(r *Receipt) { r.RequestID = "" }},
		{"extproc-marker", func(r *Receipt) { r.ExtProcMarker = "wrong" }},
		{"body-digest", func(r *Receipt) { r.BodyDigest = "wrong" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			receipt := valid
			test.change(&receipt)
			if err := receipt.Verify("pool-a"); err == nil {
				t.Fatal("accepted invalid receipt")
			}
		})
	}
}
