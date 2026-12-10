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
	"github.com/praxis-proxy/e2e-framework/klient/portforward"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

func TestGridGatewayRoutesToPreferredProvider(t *testing.T) {
	t.Parallel()
	f := features.New("Grid gateway routes requests to the preferred provider").
		WithLabel("suite", readonlySuite).
		Assess("an OpenAI request reaches mock-a with injected provider credentials", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := readonlyProviders[0]
			cl := c.Client()
			var baseline grid.Overlay
			var baselineError error
			err := wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: readonlyOverlayConfigMapName, Namespace: readonlyNamespace}}, func(object k8s.Object) bool {
				baseline, baselineError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if baselineError != nil {
					return false
				}
				baselineError = func(o grid.Overlay) error {
					if !o.ClustersEqual([]string{readonlyProviders[0].ResourceName, readonlyProviders[1].ResourceName}) {
						return fmt.Errorf("candidate order = %v, want A then B", o.Clusters())
					}
					return nil
				}(baseline)
				return baselineError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "both providers ranked A then B", err, baselineError)
				t.Fatalf("initial overlay: %v", err)
			}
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
						if mounted.Revision.Value != baseline.Revision.Value {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, baseline.Revision.Value)
						}
						return nil
					}()
					return lastMountedConfigError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway mounted configuration: %v; last observation: %v", err, lastMountedConfigError)
				}
			}
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, readonlyNamespace, readonlyGatewayName, []string{"cat", "/etc/praxis/praxis.yaml"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.PraxisConfig
						if err := yaml.Unmarshal([]byte(raw), &mounted); err != nil {
							return fmt.Errorf("mounted praxis.yaml is not valid YAML: %w", err)
						}
						if got := mounted.CandidateClusters(); len(got) == 0 || got[0] != providerA.ResourceName {
							return fmt.Errorf("mounted candidate order is %v, want %q at rank 0", got, providerA.ResourceName)
						}
						return nil
					}()
					return lastMountedConfigError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway mounted configuration: %v; last observation: %v", err, lastMountedConfigError)
				}
			}

			sessionForward, err := portforward.Service(ctx, c.Client().RESTConfig(), readonlyNamespace, readonlyGatewayName, 8080)
			if err != nil {
				t.Fatal(err)
			}
			session := gatewayclient.New(("http://" + sessionForward.Addr()), gatewayclient.WithTimeout(15*time.Second))

			defer sessionForward.Close()
			var response traffic.Response
			var responseError error
			if err := wait.For(func(ctx context.Context) (bool, error) {
				response, responseError = session.Chat(ctx, "preferred-provider")
				if responseError == nil {
					responseError = response.Verify(providerA.Identity)
				}
				return responseError == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerA.Identity, err, responseError)
			}

			t.Logf("gateway routed to %s with status %d", response.Provider, response.StatusCode)
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
