//go:build e2e

package readonly

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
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

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
)

func TestGridProvidersReportAvailable(t *testing.T) {
	t.Parallel()
	f := features.New("Grid reports current provider readiness and site matching").
		WithLabel("suite", readonlySuite).
		Assess("both providers are Available for their current generation and expected site", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, provider := range readonlyProviders {
				resource := &gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: provider.ResourceName}}
				if err := wait.For(conditions.New(c.Client().Resources()).ResourceMatch(resource, func(object k8s.Object) bool {
					actual := object.(*gridv1alpha1.InferenceProvider)
					status := actual.Status
					return status.Phase != nil && *status.Phase == "Available" &&
						status.ObservedGeneration != nil && int64(*status.ObservedGeneration) == actual.Generation &&
						status.MatchingSites != nil && len(*status.MatchingSites) == 1 && (*status.MatchingSites)[0] == readonlySiteName &&
						(status.Reason == nil || *status.Reason == "")
				}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("provider %s did not become Available for the current generation and expected site: %v; status: %+v", provider.ResourceName, err, resource.Status)
				}
			}
			return ctx
		}).Feature()
	environment.Test(t, f)
}

func TestGridRanksProvidersByQueueSignal(t *testing.T) {
	t.Parallel()
	f := features.New("exported queue signals agree with Grid candidate ranks").
		WithLabel("suite", readonlySuite).
		Assess("mock-a exports less queue pressure than mock-b and has the better explicit rank", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			queues := make(map[string]float64, len(readonlyProviders))
			for _, provider := range readonlyProviders {
				want, err := strconv.ParseFloat(provider.BaselineQueue, 64)
				if err != nil {
					t.Fatal(err)
				}
				err = func() error {
					var lastErr error
					err := wait.For(func(ctx context.Context) (bool, error) {
						lastErr = func(ctx context.Context) error {
							actual, err := readProviderQueueDepth(ctx, c, readonlyNamespace, readonlyQueueMetric, provider)
							if err != nil {
								return err
							}
							if math.Abs(actual-want) > 1e-6 {
								return fmt.Errorf("queue depth = %g, want %g", actual, want)
							}
							queues[provider.ResourceName] = actual
							return nil
						}(ctx)
						return lastErr == nil, nil
					}, wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate())
					if err != nil {
						return fmt.Errorf("%s: %w; last observation: %v", "exported queue depth for "+provider.ResourceName, err, lastErr)
					}
					return nil
				}()
				if err != nil {
					t.Fatal(err)
				}
			}
			var overlay grid.Overlay
			var overlayError error
			err := wait.For(conditions.New(c.Client().Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: readonlyOverlayConfigMapName, Namespace: readonlyNamespace}}, func(object k8s.Object) bool {
				overlay, overlayError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if overlayError != nil {
					return false
				}
				overlayError = func(o grid.Overlay) error {
					if !o.ClustersEqual([]string{readonlyProviders[0].ResourceName, readonlyProviders[1].ResourceName}) {
						return fmt.Errorf("candidate order = %v, want mock-a then mock-b", o.Clusters())
					}
					for i, candidate := range o.Overlay.Candidates {
						if candidate.Rank != i {
							return fmt.Errorf("candidate %s rank = %d, want %d", candidate.Cluster, candidate.Rank, i)
						}
						if i > 0 && queues[o.Overlay.Candidates[i-1].Cluster] >= queues[candidate.Cluster] {
							return fmt.Errorf("candidate ranks disagree with exported queues: %v", queues)
						}
					}
					return nil
				}(overlay)
				return overlayError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "queue signal and rank agreement", err, overlayError)
				t.Fatal(err)
			}
			t.Logf("exported queue depths %v agree with candidate ranks 0 and 1", queues)
			return ctx
		}).Feature()
	environment.Test(t, f)
}

// Read the backend's actual exporter rather than inferring its signal from the
// Deployment environment. The upstream provider status does not expose samples.
func readProviderQueueDepth(ctx context.Context, c *envconf.Config, namespace, queueMetric string, provider grid.Provider) (float64, error) {
	forward, err := portforward.Service(ctx, c.Client().RESTConfig(), namespace, provider.DeploymentName(), 8080)
	if err != nil {
		return 0, err
	}
	defer forward.Close()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, ("http://"+forward.Addr())+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("provider metrics returned HTTP %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && fields[0] == queueMetric {
			value, err := strconv.ParseFloat(fields[1], 64)
			if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
				return 0, fmt.Errorf("invalid normalized queue metric %q", fields[1])
			}
			return value, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("provider metrics did not contain %s", queueMetric)
}
