// Package testenv contains Grid-specific build and operator setup.
// Test packages own their native framework environments and cluster lifecycles.
package testenv

const (
	SystemNamespace    = "grid-system"
	OperatorImage      = "grid-operator"
	MockProvidersImage = "grid-mock-providers"
	GatewayImage       = "ghcr.io/praxis-proxy/grid-ai-rollup"
	GatewayTag         = "v0.1.1"
)
