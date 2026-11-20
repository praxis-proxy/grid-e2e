//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
	"github.com/praxis-proxy/dockyard/funcs"
)

// TestGridRendersOverlay is the first qualification slice: with the Grid operator running
// and a healthy mock InferenceProvider, Grid must reconcile its CRs into the consumer
// gateway's Praxis routing overlay — the praxis-consumer-config ConfigMap carrying an
// intelligent_route block with the mock provider as a candidate.
func TestGridRendersOverlay(t *testing.T) {
	f := features.New("Grid renders a consumer routing overlay from its CRs").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("the operator publishes praxis-consumer-config with the mock candidate", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var cm corev1.ConfigMap
			err := funcs.Retry(ctx, 3*time.Minute, 3*time.Second, "praxis-consumer-config rendered", func(ctx context.Context) error {
				if err := c.Client().Resources().Get(ctx, consumerOverlayCM, tenantNamespace, &cm); err != nil {
					return err
				}
				if cm.Labels["app.kubernetes.io/managed-by"] != "grid-operator" {
					return fmt.Errorf("not yet owned by grid-operator (labels=%v)", cm.Labels)
				}
				praxis := cm.Data["praxis.yaml"]
				if praxis == "" {
					return fmt.Errorf("praxis.yaml is empty")
				}
				if !strings.Contains(praxis, "intelligent_route") {
					return fmt.Errorf("praxis.yaml has no intelligent_route filter")
				}
				if !strings.Contains(praxis, "mock") {
					return fmt.Errorf("praxis.yaml has no mock candidate yet")
				}
				return nil
			})
			if err != nil {
				t.Fatalf("overlay did not render: %v", err)
			}
			t.Logf("rendered praxis.yaml:\n%s", cm.Data["praxis.yaml"])
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
