//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
	"github.com/praxis-proxy/dockyard/funcs"
)

// routingOverlay is the operator's rendered overlay document (data key
// routing-overlay.json): a content-addressed revision plus the candidate set for the
// consumer gateway. Only the fields this slice asserts on are modelled.
type routingOverlay struct {
	Revision struct {
		Value string `json:"value"`
	} `json:"revision"`
	Scope struct {
		Network string `json:"network"`
		Gateway string `json:"gateway"`
	} `json:"scope"`
	Overlay struct {
		Candidates []struct {
			Name    string `json:"name"`
			Cluster string `json:"cluster"`
			Site    string `json:"site"`
		} `json:"candidates"`
	} `json:"overlay"`
}

// TestGridRendersOverlay is the first qualification slice: with the Grid operator running
// and a healthy mock InferenceProvider, Grid must reconcile its CRs into the consumer
// gateway's routing overlay — the grid-overlay-<network>-<gateway> ConfigMap in the tenant
// namespace, whose routing-overlay.json carries a content-addressed revision and the mock
// provider as a candidate.
func TestGridRendersOverlay(t *testing.T) {
	f := features.New("Grid renders a consumer routing overlay from its CRs").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("the operator publishes the overlay ConfigMap with the mock candidate", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var cm corev1.ConfigMap
			var overlay routingOverlay
			err := funcs.Retry(ctx, 3*time.Minute, 3*time.Second, "overlay ConfigMap rendered", func(ctx context.Context) error {
				if err := c.Client().Resources().Get(ctx, consumerOverlayCM, tenantNamespace, &cm); err != nil {
					return err
				}
				if cm.Labels["app.kubernetes.io/managed-by"] != "grid-operator" {
					return fmt.Errorf("not yet owned by grid-operator (labels=%v)", cm.Labels)
				}
				raw := cm.Data["routing-overlay.json"]
				if raw == "" {
					return fmt.Errorf("routing-overlay.json is empty")
				}
				overlay = routingOverlay{}
				if err := json.Unmarshal([]byte(raw), &overlay); err != nil {
					return fmt.Errorf("routing-overlay.json is not valid JSON: %w", err)
				}
				if overlay.Revision.Value == "" {
					return fmt.Errorf("overlay has no content-addressed revision")
				}
				if overlay.Scope.Network != "e2e" || overlay.Scope.Gateway != "consumer-gateway" {
					return fmt.Errorf("unexpected overlay scope: %+v", overlay.Scope)
				}
				for _, cand := range overlay.Overlay.Candidates {
					if cand.Name == "mock-model" && cand.Cluster == "mock-a" && cand.Site == "e2e" {
						return nil
					}
				}
				return fmt.Errorf("mock-model candidate not present yet (candidates=%+v)", overlay.Overlay.Candidates)
			})
			if err != nil {
				t.Fatalf("overlay did not render: %v", err)
			}
			t.Logf("rendered overlay revision %s with %d candidate(s)", overlay.Revision.Value, len(overlay.Overlay.Candidates))
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
