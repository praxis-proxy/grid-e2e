//go:build e2e

// Package llmd owns simulator pools, Grid ingress and ExtProc qualification.
package llmd

import (
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

type llmdReceipt = traffic.Receipt
type simulatorEvidence = traffic.SimulatorEvidence

var verifySimulatorEvidence = traffic.VerifySimulatorEvidence

const (
	gridSystemNamespace = testenv.SystemNamespace
)
