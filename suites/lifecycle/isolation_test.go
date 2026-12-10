//go:build e2e

package lifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/portforward"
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
	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

const isolationGatewayName = "consumer-gateway"

var isolationNamespaces = []string{"grid-lifecycle-isolation-a", "grid-lifecycle-isolation-b"}

func TestDeletingOneFixtureLeavesAnotherServing(t *testing.T) {
	t.Parallel()

	feature := features.New("independent test topologies").
		WithLabel("suite", lifecycleSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, name := range isolationNamespaces {
				providers := []grid.Provider{
					{Name: "a", ResourceName: name + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
					{Name: "b", ResourceName: name + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
				}
				for _, resource := range []k8s.Object{
					&corev1.Namespace{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
						ObjectMeta: metav1.ObjectMeta{
							Name: name,
							Labels: map[string]string{
								"app.kubernetes.io/part-of": "grid-e2e",
							},
						},
					},
					&rbacv1.RoleBinding{
						TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
						ObjectMeta: metav1.ObjectMeta{
							Name:      "grid-operator-resources",
							Namespace: name,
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
							Namespace: name,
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
							Namespace: name,
						},
						Type: "Opaque",
						StringData: map[string]string{
							"token": "mock-token",
						},
					},
					&gridv1alpha1.GridNetwork{
						TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
						ObjectMeta: metav1.ObjectMeta{
							Name: name,
						},
						Spec: gridv1alpha1.GridNetworkSpec{
							GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
								{
									ConsumerConfig: &gridv1alpha1.ConsumerConfig{
										ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
											{
												Address: "mock-inference-a." + name + ".svc.cluster.local:8080",
												Cluster: name + "-a",
												Transport: &gridv1alpha1.Transport{
													Mode: "plaintext",
												},
											},
											{
												Address: "mock-inference-b." + name + ".svc.cluster.local:8080",
												Cluster: name + "-b",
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
									Namespace: name,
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
							Name: name,
							Labels: map[string]string{
								"grid.praxis-proxy.io/site": name,
							},
						},
						Spec: gridv1alpha1.GridSiteSpec{
							GridNetworkRef: name,
							Region:         ptr.To("us-west-2"),
							Zone:           ptr.To("us-west-2a"),
						},
					},
					&gridv1alpha1.InferenceProvider{
						TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
						ObjectMeta: metav1.ObjectMeta{
							Name: name + "-a",
						},
						Spec: gridv1alpha1.InferenceProviderSpec{
							Auth: &gridv1alpha1.Auth{
								SecretRef: &gridv1alpha1.SecretRef{
									Key:       ptr.To("token"),
									Name:      "mock-credential-a",
									Namespace: name,
								},
								Strategy: "bearer_token",
							},
							BackendKind:    "local_model",
							Endpoint:       "http://mock-inference-a." + name + ".svc.cluster.local:8080",
							GridNetworkRef: name,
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
									"grid.praxis-proxy.io/site": name,
								}),
							},
						},
					},
					&gridv1alpha1.InferenceProvider{
						TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
						ObjectMeta: metav1.ObjectMeta{
							Name: name + "-b",
						},
						Spec: gridv1alpha1.InferenceProviderSpec{
							Auth: &gridv1alpha1.Auth{
								SecretRef: &gridv1alpha1.SecretRef{
									Key:       ptr.To("token"),
									Name:      "mock-credential-b",
									Namespace: name,
								},
								Strategy: "bearer_token",
							},
							BackendKind:    "local_model",
							Endpoint:       "http://mock-inference-b." + name + ".svc.cluster.local:8080",
							GridNetworkRef: name,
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
									"grid.praxis-proxy.io/site": name,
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
				if _, err := envfuncs.Helm(helm.Chart{Release: "providers", Chart: testenv.Chart("grid-mock-providers"), Namespace: name, Values: providerValues})(ctx, c); err != nil {
					t.Fatal(err)
				}
				for _, provider := range providers {
					if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(provider.DeploymentName(), name), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
						t.Fatal(err)
					}
				}

				if _, err := envfuncs.Helm(helm.Chart{
					Release: "consumer-gateway", Chart: testenv.Chart("praxis-gateway"), Namespace: name,
					Values: map[string]any{
						"fullnameOverride":   "consumer-gateway",
						"podSecurityContext": map[string]any{"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000},
						"image":              map[string]any{"repository": testenv.GatewayImage, "tag": testenv.GatewayTag, "pullPolicy": "IfNotPresent"},
						"config":             map[string]any{"existingConfigMap": "praxis-consumer-config", "key": "praxis.yaml"},
						"overlay":            map[string]any{"enabled": true, "existingConfigMap": "grid-overlay-" + name + "-consumer-gateway"},
						"credentials": []any{
							map[string]any{"name": "mock-credential-a", "mountPath": "/run/secrets/grid-credentials/mock-credential-a", "optional": false},
							map[string]any{"name": "mock-credential-b", "mountPath": "/run/secrets/grid-credentials/mock-credential-b", "optional": false},
						},
					},
				})(ctx, c); err != nil {
					t.Fatal(err)
				}
				if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(isolationGatewayName, name), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
					t.Fatal(err)
				}

			}
			return ctx
		}).
		Assess("both independent gateways initially serve mock-a", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			for _, namespace := range isolationNamespaces {
				forward, err := portforward.Service(ctx, c.Client().RESTConfig(), namespace, isolationGatewayName, 8080)
				if err != nil {
					t.Fatal(err)
				}
				defer forward.Close()
				client := gatewayclient.New(("http://" + forward.Addr()), gatewayclient.WithTimeout(15*time.Second))
				{
					var response traffic.Response
					var responseError error
					if err := wait.For(func(ctx context.Context) (bool, error) {
						response, responseError = client.Chat(ctx, "isolation-baseline")
						if responseError == nil {
							responseError = response.Verify("mock-a")
						}
						return responseError == nil, nil
					}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
						t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", "mock-a", err, responseError)
					}
				}
			}
			return ctx
		}).
		Assess("deleting one topology preserves the other", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			first, second := isolationNamespaces[0], isolationNamespaces[1]
			if first == second {
				t.Fatal("topologies share resource identities")
			}
			if err := grid.Remove(ctx, c.Client(), first, first, first, first+"-a", first+"-b"); err != nil {
				t.Fatal(err)
			}
			forward, err := portforward.Service(ctx, c.Client().RESTConfig(), second, isolationGatewayName, 8080)
			if err != nil {
				t.Fatal(err)
			}
			defer forward.Close()
			response, err := (gatewayclient.New(("http://" + forward.Addr()), gatewayclient.WithTimeout(15*time.Second))).Chat(ctx, "surviving-topology")
			if err != nil {
				t.Fatal(err)
			}
			if err := response.Verify("mock-a"); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				return ctx
			}
			for i := len(isolationNamespaces) - 1; i >= 0; i-- {
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
				namespace := isolationNamespaces[i]
				err := grid.Remove(cleanupCtx, c.Client(), namespace, namespace, namespace, namespace+"-a", namespace+"-b")
				cancel()
				if err != nil {
					t.Errorf("remove test resources: %v", err)
				}
			}
			return ctx
		}).Feature()
	environment.Test(t, feature)
}
