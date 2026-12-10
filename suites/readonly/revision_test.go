//go:build e2e

package readonly

import (
	"bytes"
	"context"
	"encoding/json"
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
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
)

func TestGridReportsDistributedOverlayRevision(t *testing.T) {
	t.Parallel()
	f := features.New("Grid distribution status agrees with the published and mounted overlay").
		WithLabel("suite", readonlySuite).
		Assess("current Distributed status identifies the actual ConfigMap and revision", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var revision string
			err := func() error {
				var lastErr error
				err := wait.For(conditions.New(c.Client().Resources()).ResourceMatch(&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: readonlyNetworkName}}, func(object k8s.Object) bool {
					lastErr = func(ctx context.Context) error {
						network := object.(*gridv1alpha1.GridNetwork)
						if network.Status.OverlayStatus == nil {
							return fmt.Errorf("GridNetwork has no overlay status")
						}
						for _, status := range *network.Status.OverlayStatus {
							if status.GatewayName != readonlyGatewayName || status.Namespace != readonlyNamespace {
								continue
							}
							if ptr.Deref(status.Phase, "") != "Distributed" || ptr.Deref(status.Reason, "") != "" || (status.ObservedGeneration == nil || int64(*status.ObservedGeneration) != network.Generation) {
								return fmt.Errorf("overlay status is not current and Distributed: %+v (network generation %d)", status, network.GetGeneration())
							}
							if status.ConfigMapName != readonlyOverlayConfigMapName {
								return fmt.Errorf("status names ConfigMap %q, want %q", status.ConfigMapName, readonlyOverlayConfigMapName)
							}
							var cm corev1.ConfigMap
							if err := c.Client().Resources().Get(ctx, status.ConfigMapName, status.Namespace, &cm); err != nil {
								return err
							}
							var overlay grid.Overlay
							if err := json.Unmarshal([]byte(cm.Data["routing-overlay.json"]), &overlay); err != nil {
								return err
							}
							published := overlay.Revision.Value
							if published == "" || status.RenderedRevision != published || status.DistributedRevision != published || status.ContentDigest != published {
								return fmt.Errorf("status revisions disagree with published revision %q: %+v", published, status)
							}
							if ptr.Deref(status.ConfigMapResourceVersion, "") != cm.ResourceVersion {
								return fmt.Errorf("status ConfigMap resourceVersion %q differs from actual %q", ptr.Deref(status.ConfigMapResourceVersion, ""), cm.ResourceVersion)
							}
							if status.CandidateCount == nil || *status.CandidateCount != len(readonlyProviders) || *status.CandidateCount != len(overlay.Overlay.Candidates) {
								return fmt.Errorf("status candidate count %d, published %d, want %d", ptr.Deref(status.CandidateCount, 0), len(overlay.Overlay.Candidates), len(readonlyProviders))
							}
							revision = published
							return nil
						}
						return fmt.Errorf("no overlay status for gateway %s/%s", readonlyNamespace, readonlyGatewayName)
					}(ctx)
					return lastErr == nil
				}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate())
				if err != nil {
					return fmt.Errorf("%s: %w; last observation: %v", "consistent Distributed overlay status", err, lastErr)
				}
				return nil
			}()
			if err != nil {
				t.Fatal(err)
			}
			// This proves volume delivery, not the proxy's active in-memory revision.
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, readonlyNamespace, readonlyGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.Overlay
						if err := json.Unmarshal([]byte(raw), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != revision {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, revision)
						}
						return nil
					}()
					return lastMountedConfigError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway mounted configuration: %v; last observation: %v", err, lastMountedConfigError)
				}
			}
			t.Logf("operator status, published overlay, and gateway mount agree on revision %s", revision)
			return ctx
		}).Feature()
	environment.Test(t, f)
}
