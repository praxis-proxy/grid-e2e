//go:build e2e

package pressure

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const recoveryNamespace = "grid-pressure-recovery"

const (
	recoveryNetworkName          = recoveryNamespace
	recoverySiteName             = recoveryNamespace
	recoveryOverlayConfigMapName = "grid-overlay-" + recoveryNamespace + "-consumer-gateway"
)

var recoveryProviders = []grid.Provider{
	{Name: "a", ResourceName: recoveryNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: recoveryNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestRecoveryRestoresPreferred is the recovery stage: once the load lifts (mock-a's queue
// depth drops back), the operator must re-score and restore mock-a to rank 0.
func TestRecoveryRestoresPreferred(t *testing.T) {
	f := features.New("overlay recovers the preferred provider when load lifts").
		WithLabel("suite", pressureSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: recoveryNamespace,
						Labels: map[string]string{
							"app.kubernetes.io/part-of": "grid-e2e",
						},
					},
				},
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: recoveryNamespace,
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
						Namespace: recoveryNamespace,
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
						Namespace: recoveryNamespace,
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: recoveryNamespace,
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "mock-inference-a." + recoveryNamespace + ".svc.cluster.local:8080",
											Cluster: recoveryNamespace + "-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "mock-inference-b." + recoveryNamespace + ".svc.cluster.local:8080",
											Cluster: recoveryNamespace + "-b",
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
								Namespace: recoveryNamespace,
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
						Name: recoveryNamespace,
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": recoveryNamespace,
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: recoveryNamespace,
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: recoveryNamespace + "-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-a",
								Namespace: recoveryNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-a." + recoveryNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: recoveryNamespace,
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
								"grid.praxis-proxy.io/site": recoveryNamespace,
							}),
						},
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: recoveryNamespace + "-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-b",
								Namespace: recoveryNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-b." + recoveryNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: recoveryNamespace,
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
								"grid.praxis-proxy.io/site": recoveryNamespace,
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
			if _, err := envfuncs.Helm(helm.Chart{Release: "providers", Chart: testenv.Chart("grid-mock-providers"), Namespace: recoveryNamespace, Values: providerValues})(ctx, c); err != nil {
				t.Fatal(err)
			}
			for _, provider := range recoveryProviders {
				if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(provider.DeploymentName(), recoveryNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
					t.Fatal(err)
				}
			}

			return ctx
		}).
		Assess("relieving mock-a restores it to rank 0", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := recoveryProviders[0]
			providerB := recoveryProviders[1]
			cl := c.Client()
			var baseline grid.Overlay
			var baselineError error
			err := wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: recoveryOverlayConfigMapName, Namespace: recoveryNamespace}}, func(object k8s.Object) bool {
				baseline, baselineError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if baselineError != nil {
					return false
				}
				baselineError = func(o grid.Overlay) error {
					if !o.ClustersEqual([]string{recoveryProviders[0].ResourceName, recoveryProviders[1].ResourceName}) {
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

			// Drive into the rerouted state first.
			if err := grid.SetQueueDepth(ctx, cl, recoveryNamespace, providerA, "0.9"); err != nil {
				t.Fatalf("apply pressure to mock-a: %v", err)
			}
			{
				var rerouted grid.Overlay
				var reroutedError error
				err := wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: recoveryOverlayConfigMapName, Namespace: recoveryNamespace}}, func(object k8s.Object) bool {
					rerouted, reroutedError = grid.ParseOverlay(object.(*corev1.ConfigMap))
					if reroutedError != nil {
						return false
					}
					reroutedError = func(o grid.Overlay) error {
						if o.Top() != providerB.ResourceName {
							return fmt.Errorf("mock-b not preferred yet, order is %v", o.Clusters())
						}
						return nil
					}(rerouted)
					return reroutedError == nil
				}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
				if err != nil {
					err = fmt.Errorf("%s: %w; last observation: %v", "reroute to mock-b", err, reroutedError)
					t.Fatalf("setup: overlay did not reroute: %v", err)
				}
			}

			// Lift the load: mock-a must reclaim rank 0.
			if err := grid.SetQueueDepth(ctx, cl, recoveryNamespace, providerA, "0.1"); err != nil {
				t.Fatalf("relieve mock-a: %v", err)
			}
			var o grid.Overlay
			var oError error
			err = wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: recoveryOverlayConfigMapName, Namespace: recoveryNamespace}}, func(object k8s.Object) bool {
				o, oError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if oError != nil {
					return false
				}
				oError = func(o grid.Overlay) error {
					if len(o.Overlay.Candidates) != 2 {
						return fmt.Errorf("want 2 candidates, have %v", o.Clusters())
					}
					if o.Top() != providerA.ResourceName {
						return fmt.Errorf("mock-a not restored yet, order is %v", o.Clusters())
					}
					return nil
				}(o)
				return oError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "recover mock-a", err, oError)
				t.Fatalf("overlay did not recover: %v", err)
			}
			t.Logf("recovered: candidate order %v (rev %.12s)", o.Clusters(), o.Revision.Value)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				return ctx
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
			defer cancel()
			if err := grid.Remove(cleanupCtx, c.Client(), recoveryNamespace, recoveryNetworkName, recoverySiteName, recoveryProviders[0].ResourceName, recoveryProviders[1].ResourceName); err != nil {
				t.Errorf("remove test resources: %v", err)
			}
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
