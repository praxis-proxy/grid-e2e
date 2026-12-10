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

const rerouteNamespace = "grid-pressure-reroute"

const (
	rerouteNetworkName          = rerouteNamespace
	rerouteSiteName             = rerouteNamespace
	rerouteOverlayConfigMapName = "grid-overlay-" + rerouteNamespace + "-consumer-gateway"
)

var rerouteProviders = []grid.Provider{
	{Name: "a", ResourceName: rerouteNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: rerouteNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestPressureReroutesTraffic is the pressure-reroute stage: loading the preferred provider
// (raising mock-a's queue depth) must make the operator re-score, demote it, and publish a
// new overlay revision with mock-b preferred.
func TestPressureReroutesTraffic(t *testing.T) {
	f := features.New("overlay reroutes away from a loaded provider").
		WithLabel("suite", pressureSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: rerouteNamespace,
						Labels: map[string]string{
							"app.kubernetes.io/part-of": "grid-e2e",
						},
					},
				},
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: rerouteNamespace,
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
						Namespace: rerouteNamespace,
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
						Namespace: rerouteNamespace,
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: rerouteNamespace,
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "mock-inference-a." + rerouteNamespace + ".svc.cluster.local:8080",
											Cluster: rerouteNamespace + "-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "mock-inference-b." + rerouteNamespace + ".svc.cluster.local:8080",
											Cluster: rerouteNamespace + "-b",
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
								Namespace: rerouteNamespace,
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
						Name: rerouteNamespace,
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": rerouteNamespace,
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: rerouteNamespace,
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: rerouteNamespace + "-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-a",
								Namespace: rerouteNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-a." + rerouteNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: rerouteNamespace,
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
								"grid.praxis-proxy.io/site": rerouteNamespace,
							}),
						},
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: rerouteNamespace + "-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-b",
								Namespace: rerouteNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-b." + rerouteNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: rerouteNamespace,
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
								"grid.praxis-proxy.io/site": rerouteNamespace,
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
			if _, err := envfuncs.Helm(helm.Chart{Release: "providers", Chart: testenv.Chart("grid-mock-providers"), Namespace: rerouteNamespace, Values: providerValues})(ctx, c); err != nil {
				t.Fatal(err)
			}
			for _, provider := range rerouteProviders {
				if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(provider.DeploymentName(), rerouteNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
					t.Fatal(err)
				}
			}

			return ctx
		}).
		Assess("loading mock-a promotes mock-b to rank 0 under a new revision", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := rerouteProviders[0]
			providerB := rerouteProviders[1]
			cl := c.Client()
			var base grid.Overlay
			var baseError error
			err := wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: rerouteOverlayConfigMapName, Namespace: rerouteNamespace}}, func(object k8s.Object) bool {
				base, baseError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if baseError != nil {
					return false
				}
				baseError = func(o grid.Overlay) error {
					if !o.ClustersEqual([]string{rerouteProviders[0].ResourceName, rerouteProviders[1].ResourceName}) {
						return fmt.Errorf("candidate order = %v, want A then B", o.Clusters())
					}
					return nil
				}(base)
				return baseError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "both providers ranked A then B", err, baseError)
				t.Fatalf("initial overlay: %v", err)
			}

			if err := grid.SetQueueDepth(ctx, cl, rerouteNamespace, providerA, "0.9"); err != nil {
				t.Fatalf("apply pressure to mock-a: %v", err)
			}
			var o grid.Overlay
			var oError error
			err = wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: rerouteOverlayConfigMapName, Namespace: rerouteNamespace}}, func(object k8s.Object) bool {
				o, oError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if oError != nil {
					return false
				}
				oError = func(o grid.Overlay) error {
					if o.Top() != providerB.ResourceName {
						return fmt.Errorf("mock-b not preferred yet, order is %v", o.Clusters())
					}
					if o.Revision.Value == base.Revision.Value {
						return fmt.Errorf("revision unchanged (%.12s) despite reroute", o.Revision.Value)
					}
					return nil
				}(o)
				return oError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "reroute to mock-b", err, oError)
				t.Fatalf("overlay did not reroute under pressure: %v", err)
			}
			t.Logf("rerouted: %v → %v (rev %.12s → %.12s)", base.Clusters(), o.Clusters(), base.Revision.Value, o.Revision.Value)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				return ctx
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
			defer cancel()
			if err := grid.Remove(cleanupCtx, c.Client(), rerouteNamespace, rerouteNetworkName, rerouteSiteName, rerouteProviders[0].ResourceName, rerouteProviders[1].ResourceName); err != nil {
				t.Errorf("remove test resources: %v", err)
			}
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
