//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
)

// TestGridRendersOverlay is the baseline qualification stage: with the operator running and
// both mock providers healthy, Grid reconciles its CRs into the routing-overlay ConfigMap —
// a content-addressed revision whose ranked candidate set carries both backends, with the
// lower-queue-depth provider (mock-a@0.1) preferred over mock-b@0.2.
func TestGridRendersOverlay(t *testing.T) {
	f := features.New("Grid renders a consumer routing overlay from its CRs").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("the overlay ranks both healthy providers, mock-a first", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			o, err := waitOverlay(ctx, c.Client(), 3*time.Minute, "baseline overlay", func(o routingOverlay) error {
				if o.Scope.Network != "e2e" || o.Scope.Gateway != "consumer-gateway" {
					return fmt.Errorf("unexpected overlay scope: %+v", o.Scope)
				}
				if len(o.Overlay.Candidates) != 2 {
					return fmt.Errorf("want 2 candidates, have %v", o.clusters())
				}
				if o.top() != "mock-a" {
					return fmt.Errorf("want mock-a preferred, candidate order is %v", o.clusters())
				}
				return nil
			})
			if err != nil {
				t.Fatalf("baseline overlay did not converge: %v", err)
			}
			t.Logf("baseline overlay revision %s, candidate order %v", o.Revision.Value[:12], o.clusters())
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
