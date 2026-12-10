//go:build e2e

package readonly

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/praxis-proxy/grid-e2e/internal/grid"
)

// TestGridRendersOverlay is the baseline qualification stage: with the operator running and
// both mock providers healthy, Grid reconciles its CRs into the routing-overlay ConfigMap —
// a content-addressed revision whose ranked candidate set carries both backends, with the
// lower-queue-depth provider (mock-a@0.1) preferred over mock-b@0.2.
func TestGridRendersOverlay(t *testing.T) {
	t.Parallel()
	f := features.New("Grid renders a consumer routing overlay from its CRs").
		WithLabel("suite", readonlySuite).
		Assess("the overlay ranks both healthy providers, mock-a first", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := readonlyProviders[0]
			var o grid.Overlay
			var oError error
			err := wait.For(conditions.New(c.Client().Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: readonlyOverlayConfigMapName, Namespace: readonlyNamespace}}, func(object k8s.Object) bool {
				o, oError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if oError != nil {
					return false
				}
				oError = func(o grid.Overlay) error {
					if o.Scope.Network != readonlyNetworkName || o.Scope.Gateway != readonlyGatewayName {
						return fmt.Errorf("unexpected overlay scope: %+v", o.Scope)
					}
					if !o.ClustersEqual([]string{readonlyProviders[0].ResourceName, readonlyProviders[1].ResourceName}) {
						return fmt.Errorf("want 2 candidates, have %v", o.Clusters())
					}
					if o.Top() != providerA.ResourceName {
						return fmt.Errorf("want mock-a preferred, candidate order is %v", o.Clusters())
					}
					return nil
				}(o)
				return oError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "baseline overlay", err, oError)
				t.Fatalf("baseline overlay did not converge: %v", err)
			}
			t.Logf("baseline overlay revision %.12s, candidate order %v", o.Revision.Value, o.Clusters())
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
