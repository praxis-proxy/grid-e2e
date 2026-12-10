//go:build e2e

package lifecycle

import (
	"context"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const cleanupNamespace = "grid-lifecycle-cleanup"

const (
	cleanupNetworkName = cleanupNamespace
	cleanupSiteName    = cleanupNamespace
)

var cleanupProviders = []grid.Provider{
	{Name: "a", ResourceName: cleanupNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: cleanupNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestNaturalGridNetworkCleanup deletes only this test's Grid resources in order.
// It honors finalizers; the current operator installs no GridNetwork finalizer.
func TestNaturalGridNetworkCleanup(t *testing.T) {
	t.Parallel()
	f := features.New("GridNetwork withdraws naturally and GridSite cleanup is ordered").
		WithLabel("suite", lifecycleSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: cleanupNamespace,
						Labels: map[string]string{
							"app.kubernetes.io/part-of": "grid-e2e",
						},
					},
				},
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: cleanupNamespace,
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
						Namespace: cleanupNamespace,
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
						Namespace: cleanupNamespace,
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: cleanupNamespace,
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "mock-inference-a." + cleanupNamespace + ".svc.cluster.local:8080",
											Cluster: cleanupNamespace + "-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "mock-inference-b." + cleanupNamespace + ".svc.cluster.local:8080",
											Cluster: cleanupNamespace + "-b",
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
								Namespace: cleanupNamespace,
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
						Name: cleanupNamespace,
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": cleanupNamespace,
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: cleanupNamespace,
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: cleanupNamespace + "-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-a",
								Namespace: cleanupNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-a." + cleanupNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: cleanupNamespace,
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
								"grid.praxis-proxy.io/site": cleanupNamespace,
							}),
						},
					},
				},
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: cleanupNamespace + "-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-b",
								Namespace: cleanupNamespace,
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-b." + cleanupNamespace + ".svc.cluster.local:8080",
						GridNetworkRef: cleanupNamespace,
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
								"grid.praxis-proxy.io/site": cleanupNamespace,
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
			if _, err := envfuncs.Helm(helm.Chart{Release: "providers", Chart: testenv.Chart("grid-mock-providers"), Namespace: cleanupNamespace, Values: providerValues})(ctx, c); err != nil {
				t.Fatal(err)
			}
			for _, provider := range cleanupProviders {
				if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(provider.DeploymentName(), cleanupNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
					t.Fatal(err)
				}
			}

			return ctx
		}).
		Assess("providers, GridNetwork, then GridSite disappear without finalizer stripping", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			cl := c.Client()

			// Withdraw the providers before the network so GridNetwork
			// finalization never depends on a backend that is already gone.
			for _, p := range cleanupProviders {
				if err := cl.Resources().Delete(ctx, &gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: p.ResourceName}}); err != nil && !apierrors.IsNotFound(err) {
					t.Fatalf("delete InferenceProvider %s: %v", p.ResourceName, err)
				}
			}
			for _, p := range cleanupProviders {
				if err := wait.For(conditions.New(cl.Resources()).ResourceDeleted(&gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: p.ResourceName}}), wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("InferenceProvider %s did not disappear: %v", p.ResourceName, err)
				}
			}

			// Delete the GridNetwork, honoring any installed finalizers.
			if err := cl.Resources().Delete(ctx, &gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: cleanupNetworkName}}); err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("delete GridNetwork e2e: %v", err)
			}
			if err := wait.For(conditions.New(cl.Resources()).ResourceDeleted(&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: cleanupNetworkName}}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("GridNetwork did not disappear naturally: %v", err)
			}
			if err := wait.For(conditions.New(cl.Resources()).DeploymentAvailable("grid-operator", testenv.SystemNamespace), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("operator unavailable after GridNetwork deletion: %v", err)
			}

			// The site is removed only after the network has fully withdrawn.
			if err := cl.Resources().Delete(ctx, &gridv1alpha1.GridSite{ObjectMeta: metav1.ObjectMeta{Name: cleanupSiteName}}); err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("delete GridSite e2e: %v", err)
			}
			if err := wait.For(conditions.New(cl.Resources()).ResourceDeleted(&gridv1alpha1.GridSite{ObjectMeta: metav1.ObjectMeta{Name: cleanupSiteName}}), wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("GridSite did not disappear: %v", err)
			}
			t.Log("natural cleanup complete: providers → GridNetwork → GridSite, no finalizer stripping")
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				return ctx
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
			defer cancel()
			if err := grid.Remove(cleanupCtx, c.Client(), cleanupNamespace, cleanupNetworkName, cleanupSiteName, cleanupProviders[0].ResourceName, cleanupProviders[1].ResourceName); err != nil {
				t.Errorf("remove test resources: %v", err)
			}
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
