package traffic

import (
	"fmt"
	"net/http"
)

const ExtProcMarkerValue = "grid-llmd-e2e"

// Receipt is the independently correlated response evidence for one probe.
type Receipt struct {
	RequestID     string
	ExtProcMarker string
	BodyDigest    string
	ExpectedHash  string
	Pool          string
	StatusCode    int
	Body          string
}

func (receipt Receipt) Verify(pool string) error {
	if receipt.StatusCode != http.StatusOK {
		return fmt.Errorf("status=%d body=%s", receipt.StatusCode, receipt.Body)
	}
	if receipt.Pool != pool {
		return fmt.Errorf("response oracle identifies pool %q, want %q", receipt.Pool, pool)
	}
	if receipt.RequestID == "" {
		return fmt.Errorf("simulator did not return a request ID")
	}
	if receipt.ExtProcMarker != ExtProcMarkerValue {
		return fmt.Errorf("ExtProc marker=%q, want %q", receipt.ExtProcMarker, ExtProcMarkerValue)
	}
	if receipt.BodyDigest != receipt.ExpectedHash {
		return fmt.Errorf("ExtProc body digest=%q, want %q", receipt.BodyDigest, receipt.ExpectedHash)
	}
	return nil
}
