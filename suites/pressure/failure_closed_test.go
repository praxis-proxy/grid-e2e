//go:build e2e

package pressure

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/k8s/resources"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const withdrawalNamespace = "grid-pressure-withdrawal"

const (
	withdrawalNetworkName          = withdrawalNamespace
	withdrawalSiteName             = withdrawalNamespace
	withdrawalOverlayConfigMapName = "grid-overlay-" + withdrawalNamespace + "-consumer-gateway"
)

var withdrawalProviders = []grid.Provider{
	{Name: "a", ResourceName: withdrawalNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: withdrawalNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestFailureClosedRetainsLastKnownGood is the failure-closed stage: when every provider is
// withdrawn (scaled to 0 → health checks fail), the operator must NOT overwrite the overlay
// with an empty candidate set — it retains the last-known-good revision so the data plane
// keeps routing to the last valid target.
func TestFailureClosedRetainsLastKnownGood(t *testing.T) {
	f := features.New("overlay fails closed, retaining last-known-good on full withdrawal").
		WithLabel("suite", pressureSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: withdrawalNamespace,
						Labels: map[string]string{
							"app.kubernetes.io/part-of": "grid-e2e",
						},
					},
				},
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: withdrawalNamespace,
					},
					RoleRef: rbacv1.RoleRef{
						APIGroup: "rbac.authorization.k8s.io",
						Kind:     "ClusterRole",
						Name:     "grid-operator-resources",
					},
					Subjects: []rbacv1.Subject{
						{
							Kind:      "ServiceAccount",
							Name:      "grid-operator",
							Namespace: "grid-system",
						},
					},
				},
				&corev1.Secret{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "mock-credential-a",
						Namespace: withdrawalNamespace,
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
				&corev1.Secret{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "mock-credential-b",
						Namespace: withdrawalNamespace,
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: withdrawalNamespace,
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "mock-inference-a." + withdrawalNamespace + ".svc.cluster.local:8080",
											Cluster: withdrawalNamespace + "-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "mock-inference-b." + withdrawalNamespace + ".svc.cluster.local:8080",
											Cluster: withdrawalNamespace + "-b",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
									}),
									ConfigMapName:       ptr.To("praxis-consumer-config"),
									CredentialMountBase: ptr.To("/run/secrets/grid-credentials"),
									Enabled:             ptr.To(true),
									ListenerPort:        ptr.To(8080),
									TlsCertMountPath:    ptr.To("/etc/praxis/tls"),
								},
								Name:      "consumer-gateway",
								Namespace: withdrawalNamespace,
							},
						}),
						GridId: ptr.To(""),
						Region: ptr.To("us-west-2"),
						Swim: &gridv1alpha1.Swim{
							GossipNodes:      ptr.To(3),
							ProbeInterval:    ptr.To("5s"),
							SuspicionTimeout: ptr.To("10s"),
						},
						Tls: &gridv1alpha1.GridNetworkSpecTls{
							CaSecretRef:   nil,
							SiteSecretRef: nil,
							SwimKeyRef:    nil,
						},
						Zone: ptr.To("us-west-2a"),
					},
				},
				&gridv1alpha1.GridSite{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridSite"},
					ObjectMeta: metav1.ObjectMeta{
						Name: withdrawalNamespace,
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": withdrawalNamespace,
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: withdrawalNamespace,
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: withdrawalNamespace + "-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-a",
								Namespace: withdrawalNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-a." + withdrawalNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: withdrawalNamespace,
						HealthCheck: &gridv1alpha1.HealthCheck{
							Interval: ptr.To("10s"),
							Path:     ptr.To("/health"),
							Timeout:  ptr.To("5s"),
						},
						MetricsConfig: &gridv1alpha1.MetricsConfig{
							Path: ptr.To("/metrics"),
							SignalNames: &gridv1alpha1.SignalNames{
								QueueDepth: ptr.To("grid_demo_queue_depth"),
							},
						},
						Models: ptr.To([]gridv1alpha1.Models{
							{
								Capabilities: ptr.To([]string{
									"text_generation",
								}),
								ContextWindow: ptr.To(4096),
								Name:          "mock-model",
							},
						}),
						ProviderKind: "simulator",
						SiteSelector: &gridv1alpha1.SiteSelector{
							MatchLabels: ptr.To(map[string]string{
								"grid.praxis-proxy.io/site": withdrawalNamespace,
							}),
						},
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: withdrawalNamespace + "-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-b",
								Namespace: withdrawalNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-b." + withdrawalNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: withdrawalNamespace,
						HealthCheck: &gridv1alpha1.HealthCheck{
							Interval: ptr.To("10s"),
							Path:     ptr.To("/health"),
							Timeout:  ptr.To("5s"),
						},
						MetricsConfig: &gridv1alpha1.MetricsConfig{
							Path: ptr.To("/metrics"),
							SignalNames: &gridv1alpha1.SignalNames{
								QueueDepth: ptr.To("grid_demo_queue_depth"),
							},
						},
						Models: ptr.To([]gridv1alpha1.Models{
							{
								Capabilities: ptr.To([]string{
									"text_generation",
								}),
								ContextWindow: ptr.To(4096),
								Name:          "mock-model",
							},
						}),
						ProviderKind: "simulator",
						SiteSelector: &gridv1alpha1.SiteSelector{
							MatchLabels: ptr.To(map[string]string{
								"grid.praxis-proxy.io/site": withdrawalNamespace,
							}),
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatal(err)
				}
			}
			providerValues := map[string]any{
				"networkPolicy": map[string]any{"enabled": false},
				"providers": []any{
					map[string]any{"name": "a", "credentialSecret": "mock-credential-a", "credentialKey": "token", "env": map[string]any{"MOCK_PROVIDER_SITE": "mock-a", "MOCK_QUEUE_DEPTH": "0.1"}},
					map[string]any{"name": "b", "credentialSecret": "mock-credential-b", "credentialKey": "token", "env": map[string]any{"MOCK_PROVIDER_SITE": "mock-b", "MOCK_QUEUE_DEPTH": "0.2"}},
				},
			}
			if managed {
				providerValues["image"] = map[string]any{"repository": testenv.MockProvidersImage, "tag": imageTag, "pullPolicy": "Never"}
			}
			if _, err := envfuncs.Helm(helm.Chart{Release: "providers", Chart: testenv.Chart("grid-mock-providers"), Namespace: withdrawalNamespace, Values: providerValues})(ctx, c); err != nil {
				t.Fatal(err)
			}
			for _, provider := range withdrawalProviders {
				if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(provider.DeploymentName(), withdrawalNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
					t.Fatal(err)
				}
			}

			return ctx
		}).
		Assess("withdrawing all providers leaves the last overlay intact", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := withdrawalProviders[0]
			providerB := withdrawalProviders[1]
			cl := c.Client()
			var baseline grid.Overlay
			var baselineError error
			err := wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: withdrawalOverlayConfigMapName, Namespace: withdrawalNamespace}}, func(object k8s.Object) bool {
				baseline, baselineError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if baselineError != nil {
					return false
				}
				baselineError = func(o grid.Overlay) error {
					if !o.ClustersEqual([]string{withdrawalProviders[0].ResourceName, withdrawalProviders[1].ResourceName}) {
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

			// The operator shrinks the candidate set as providers go unhealthy; the
			// last-known-good is whatever single candidate was published just before the
			// final one disappears. Withdraw mock-a, settle, capture that as the baseline
			// to retain, then withdraw mock-b and assert the overlay stops changing.

			if err := cl.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: providerA.DeploymentName(), Namespace: withdrawalNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 0))}); err != nil {
				t.Fatalf("withdraw mock-a: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := cl.Resources().Get(ctx, providerA.DeploymentName(), withdrawalNamespace, &dep); err != nil {
					return false, err
				}
				desired := int32(1)
				if dep.Spec.Replicas != nil {
					desired = *dep.Spec.Replicas
				}
				if dep.Status.ObservedGeneration < dep.Generation || dep.Status.UpdatedReplicas != desired || dep.Status.Replicas != desired || dep.Status.AvailableReplicas != desired {
					return false, nil
				}
				if desired == 0 {
					selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
					if err != nil {
						return false, err
					}
					var pods corev1.PodList
					if err := cl.Resources(withdrawalNamespace).List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatal(err)
			}
			if err := grid.TouchProvider(ctx, cl, providerA); err != nil {
				t.Fatal(err)
			}

			var lastGood grid.Overlay
			var lastGoodError error
			err = wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: withdrawalOverlayConfigMapName, Namespace: withdrawalNamespace}}, func(object k8s.Object) bool {
				lastGood, lastGoodError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if lastGoodError != nil {
					return false
				}
				lastGoodError = func(o grid.Overlay) error {
					if o.ClustersEqual([]string{providerB.ResourceName}) {
						return nil
					}
					return fmt.Errorf("not yet reduced to [mock-b], order is %v", o.Clusters())
				}(lastGood)
				return lastGoodError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "overlay down to mock-b", err, lastGoodError)
				t.Fatalf("overlay did not reduce to the surviving provider: %v", err)
			}

			// Withdraw the last provider; the operator must refuse to publish an empty
			// overlay and keep lastGood in place.

			if err := cl.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: providerB.DeploymentName(), Namespace: withdrawalNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 0))}); err != nil {
				t.Fatalf("withdraw mock-b: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := cl.Resources().Get(ctx, providerB.DeploymentName(), withdrawalNamespace, &dep); err != nil {
					return false, err
				}
				desired := int32(1)
				if dep.Spec.Replicas != nil {
					desired = *dep.Spec.Replicas
				}
				if dep.Status.ObservedGeneration < dep.Generation || dep.Status.UpdatedReplicas != desired || dep.Status.Replicas != desired || dep.Status.AvailableReplicas != desired {
					return false, nil
				}
				if desired == 0 {
					selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
					if err != nil {
						return false, err
					}
					var pods corev1.PodList
					if err := cl.Resources(withdrawalNamespace).List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatal(err)
			}
			if err := grid.TouchProvider(ctx, cl, providerB); err != nil {
				t.Fatal(err)
			}

			for _, provider := range withdrawalProviders {
				resource := &gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: provider.ResourceName}}
				if err := wait.For(conditions.New(cl.Resources()).ResourceMatch(resource, func(object k8s.Object) bool {
					status := object.(*gridv1alpha1.InferenceProvider).Status
					return status.Phase != nil && *status.Phase == "Unavailable"
				}), wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("provider %s did not go Unavailable: %v", provider.ResourceName, err)
				}
			}

			// Give the operator ample time to (not) react, then assert the overlay is
			// byte-for-byte the last-known-good.
			retainedUntil := time.Now().Add(45 * time.Second)
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var configMap corev1.ConfigMap
				if err := cl.Resources().Get(ctx, withdrawalOverlayConfigMapName, withdrawalNamespace, &configMap); err != nil {
					return false, err
				}
				o, err := grid.ParseOverlay(&configMap)
				if err != nil {
					return false, err
				}
				if err := func(o grid.Overlay) error {
					if o.Revision.Value != lastGood.Revision.Value {
						return fmt.Errorf("overlay revision changed to %.12s (expected retained %.12s)", o.Revision.Value, lastGood.Revision.Value)
					}
					if len(o.Overlay.Candidates) == 0 {
						return fmt.Errorf("overlay was emptied — operator failed open")
					}
					return nil
				}(o); err != nil {
					return false, err
				}
				return !time.Now().Before(retainedUntil), nil
			}, wait.WithContext(ctx), wait.WithTimeout(50*time.Second), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("failure-closed violated: %v", err)
			}
			t.Logf("failure-closed held: retained rev %.12s with candidates %v while all providers Unavailable", lastGood.Revision.Value, lastGood.Clusters())
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				return ctx
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
			defer cancel()
			if err := grid.Remove(cleanupCtx, c.Client(), withdrawalNamespace, withdrawalNetworkName, withdrawalSiteName, withdrawalProviders[0].ResourceName, withdrawalProviders[1].ResourceName); err != nil {
				t.Errorf("remove test resources: %v", err)
			}
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
