//go:build e2e

package e2e

import (
	"context"
	"testing"

	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
)

// TestGridRendersOverlay is the first qualification slice (scaffold): once the Grid
// operator + mock providers are installed by the suite setup, assert that Grid
// reconciles its inputs into a Praxis routing-overlay ConfigMap with agreeing
// published/accepted/serving digests — the same convergence contract dockyard already
// reads for ai-gateway-controller. Filled in with the Grid fixtures.
func TestGridRendersOverlay(t *testing.T) {
	f := features.New("Grid renders a converged Praxis routing overlay").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("the Grid operator publishes a routing-overlay ConfigMap", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			t.Skip("scaffold: wire Grid operator + mock-provider deps, then assert overlay convergence")
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
