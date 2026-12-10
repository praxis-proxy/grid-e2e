//go:build e2e

package gateway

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
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

const rerouteNamespace = "grid-gateway-reroute"

const (
	rerouteNetworkName          = rerouteNamespace
	rerouteSiteName             = rerouteNamespace
	rerouteGatewayName          = "consumer-gateway"
	rerouteOverlayConfigMapName = "grid-overlay-" + rerouteNamespace + "-consumer-gateway"
)

var rerouteProviders = []grid.Provider{
	{Name: "a", ResourceName: rerouteNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: rerouteNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestGatewayReroutesUnderPressure checks that pressure changes both the
// published overlay and the backend serving real traffic. The backend identifies
// itself in the response; this direct topology has no per-request revision receipt.
func TestGatewayReroutesUnderPressure(t *testing.T) {
	f := features.New("gateway reroutes and recovers with backend attribution").
		WithLabel("suite", gatewaySuite).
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

			if _, err := envfuncs.Helm(helm.Chart{
				Release: "consumer-gateway", Chart: testenv.Chart("praxis-gateway"), Namespace: rerouteNamespace,
				Values: map[string]any{
					"fullnameOverride":   "consumer-gateway",
					"podSecurityContext": map[string]any{"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000},
					"image":              map[string]any{"repository": testenv.GatewayImage, "tag": testenv.GatewayTag, "pullPolicy": "IfNotPresent"},
					"config":             map[string]any{"existingConfigMap": "praxis-consumer-config", "key": "praxis.yaml"},
					"overlay":            map[string]any{"enabled": true, "existingConfigMap": rerouteOverlayConfigMapName},
					"credentials": []any{
						map[string]any{"name": "mock-credential-a", "mountPath": "/run/secrets/grid-credentials/mock-credential-a", "optional": false},
						map[string]any{"name": "mock-credential-b", "mountPath": "/run/secrets/grid-credentials/mock-credential-b", "optional": false},
					},
				},
			})(ctx, c); err != nil {
				t.Fatal(err)
			}
			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(rerouteGatewayName, rerouteNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatal(err)
			}

			return ctx
		}).
		Assess("baseline, pressure, and recovery requests reach the expected providers", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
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

			sessionForward, err := portforward.Service(ctx, c.Client().RESTConfig(), rerouteNamespace, rerouteGatewayName, 8080)
			if err != nil {
				t.Fatal(err)
			}
			session := gatewayclient.New(("http://" + sessionForward.Addr()), gatewayclient.WithTimeout(15*time.Second))

			defer sessionForward.Close()

			// Baseline: deliver the current overlay, then require service by mock-a.
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.Overlay
						if err := json.Unmarshal([]byte(raw), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != base.Revision.Value {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, base.Revision.Value)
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
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/praxis.yaml"}, &stdout, &stderr)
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
			var baselineResponse traffic.Response
			var baselineResponseError error
			if err := wait.For(func(ctx context.Context) (bool, error) {
				baselineResponse, baselineResponseError = session.Chat(ctx, "baseline")
				if baselineResponseError == nil {
					baselineResponseError = baselineResponse.Verify(providerA.Identity)
				}
				return baselineResponseError == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerA.Identity, err, baselineResponseError)
			}

			t.Logf("baseline: provider=%s mounted-revision=%s", baselineResponse.Provider, shortRevision(base.Revision.Value))

			// Pressure: the overlay must re-rank, and the next request must be
			// served by mock-b after the new revision is delivered.
			if err := grid.SetQueueDepth(ctx, cl, rerouteNamespace, providerA, "0.9"); err != nil {
				t.Fatalf("apply pressure to mock-a: %v", err)
			}
			var pressured grid.Overlay
			var pressuredError error
			err = wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: rerouteOverlayConfigMapName, Namespace: rerouteNamespace}}, func(object k8s.Object) bool {
				pressured, pressuredError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if pressuredError != nil {
					return false
				}
				pressuredError = func(o grid.Overlay) error {
					if o.Top() != providerB.ResourceName {
						return fmt.Errorf("mock-b not preferred yet, order is %v", o.Clusters())
					}
					if o.Revision.Value == base.Revision.Value {
						return fmt.Errorf("revision unchanged (%s) despite reroute", shortRevision(o.Revision.Value))
					}
					return nil
				}(pressured)
				return pressuredError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "reroute to mock-b", err, pressuredError)
				t.Fatalf("overlay did not reroute under pressure: %v", err)
			}
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.Overlay
						if err := json.Unmarshal([]byte(raw), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != pressured.Revision.Value {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, pressured.Revision.Value)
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
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/praxis.yaml"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.PraxisConfig
						if err := yaml.Unmarshal([]byte(raw), &mounted); err != nil {
							return fmt.Errorf("mounted praxis.yaml is not valid YAML: %w", err)
						}
						if got := mounted.CandidateClusters(); len(got) == 0 || got[0] != providerB.ResourceName {
							return fmt.Errorf("mounted candidate order is %v, want %q at rank 0", got, providerB.ResourceName)
						}
						return nil
					}()
					return lastMountedConfigError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway mounted configuration: %v; last observation: %v", err, lastMountedConfigError)
				}
			}
			var pressuredResponse traffic.Response
			var pressuredResponseError error
			if err := wait.For(func(ctx context.Context) (bool, error) {
				pressuredResponse, pressuredResponseError = session.Chat(ctx, "pressure")
				if pressuredResponseError == nil {
					pressuredResponseError = pressuredResponse.Verify(providerB.Identity)
				}
				return pressuredResponseError == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerB.Identity, err, pressuredResponseError)
			}

			t.Logf("pressured: provider=%s mounted-revision=%s", pressuredResponse.Provider, shortRevision(pressured.Revision.Value))

			// Recovery: relieving mock-a must restore both the overlay rank and
			// the provider that serves the next request.
			if err := grid.SetQueueDepth(ctx, cl, rerouteNamespace, providerA, providerA.BaselineQueue); err != nil {
				t.Fatalf("relieve mock-a: %v", err)
			}
			var recovered grid.Overlay
			var recoveredError error
			err = wait.For(conditions.New(cl.Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: rerouteOverlayConfigMapName, Namespace: rerouteNamespace}}, func(object k8s.Object) bool {
				recovered, recoveredError = grid.ParseOverlay(object.(*corev1.ConfigMap))
				if recoveredError != nil {
					return false
				}
				recoveredError = func(o grid.Overlay) error {
					if o.Top() != providerA.ResourceName {
						return fmt.Errorf("mock-a not restored yet, order is %v", o.Clusters())
					}
					return nil
				}(recovered)
				return recoveredError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "recover mock-a", err, recoveredError)
				t.Fatalf("overlay did not recover: %v", err)
			}
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.Overlay
						if err := json.Unmarshal([]byte(raw), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != recovered.Revision.Value {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, recovered.Revision.Value)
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
						err := c.Client().Resources().ExecInDeployment(ctx, rerouteNamespace, rerouteGatewayName, []string{"cat", "/etc/praxis/praxis.yaml"}, &stdout, &stderr)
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
			var recoveryResponse traffic.Response
			var recoveryResponseError error
			if err := wait.For(func(ctx context.Context) (bool, error) {
				recoveryResponse, recoveryResponseError = session.Chat(ctx, "recovery")
				if recoveryResponseError == nil {
					recoveryResponseError = recoveryResponse.Verify(providerA.Identity)
				}
				return recoveryResponseError == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerA.Identity, err, recoveryResponseError)
			}

			t.Logf("recovery: provider=%s mounted-revision=%s", recoveryResponse.Provider, shortRevision(recovered.Revision.Value))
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

// shortRevision renders a content-addressed revision for logs and failures.
func shortRevision(revision string) string {
	if len(revision) > 12 {
		return revision[:12]
	}
	return revision
}
