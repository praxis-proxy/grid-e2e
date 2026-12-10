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
	"github.com/praxis-proxy/e2e-framework/klient/k8s/resources"
	"github.com/praxis-proxy/e2e-framework/klient/portforward"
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
	"sigs.k8s.io/yaml"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

const withdrawalNamespace = "grid-gateway-withdrawal"

const (
	withdrawalNetworkName          = withdrawalNamespace
	withdrawalSiteName             = withdrawalNamespace
	withdrawalGatewayName          = "consumer-gateway"
	withdrawalOverlayConfigMapName = "grid-overlay-" + withdrawalNamespace + "-consumer-gateway"
)

var withdrawalProviders = []grid.Provider{
	{Name: "a", ResourceName: withdrawalNamespace + "-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: withdrawalNamespace + "-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

// TestGatewayWithdrawalAndRestores checks gateway unavailability and recovery.
// The base topology has no separate ExtProc service; grid-llmd exercises the
// stronger contract of withdrawing only ExtProc while ingress remains live.
func TestGatewayWithdrawalAndRestores(t *testing.T) {
	f := features.New("gateway withdrawal and restoration").
		WithLabel("suite", gatewaySuite).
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

			if _, err := envfuncs.Helm(helm.Chart{
				Release:   "consumer-gateway",
				Chart:     testenv.Chart("praxis-gateway"),
				Namespace: withdrawalNamespace,
				Values: map[string]any{
					"fullnameOverride":   "consumer-gateway",
					"podSecurityContext": map[string]any{"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000},
					"image":              map[string]any{"repository": testenv.GatewayImage, "tag": testenv.GatewayTag, "pullPolicy": "IfNotPresent"},
					"config":             map[string]any{"existingConfigMap": "praxis-consumer-config", "key": "praxis.yaml"},
					"overlay":            map[string]any{"enabled": true, "existingConfigMap": withdrawalOverlayConfigMapName},
					"credentials": []any{
						map[string]any{"name": "mock-credential-a", "mountPath": "/run/secrets/grid-credentials/mock-credential-a", "optional": false},
						map[string]any{"name": "mock-credential-b", "mountPath": "/run/secrets/grid-credentials/mock-credential-b", "optional": false},
					},
				},
			})(ctx, c); err != nil {
				t.Fatal(err)
			}
			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable(withdrawalGatewayName, withdrawalNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatal(err)
			}

			return ctx
		}).
		Assess("withdrawn gateway is unavailable and restores routing to mock-a", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			providerA := withdrawalProviders[0]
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

			// Prove the data plane is live before withdrawing it.
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, withdrawalNamespace, withdrawalGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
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
						err := c.Client().Resources().ExecInDeployment(ctx, withdrawalNamespace, withdrawalGatewayName, []string{"cat", "/etc/praxis/praxis.yaml"}, &stdout, &stderr)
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

			liveForward, err := portforward.Service(ctx, c.Client().RESTConfig(), withdrawalNamespace, withdrawalGatewayName, 8080)
			if err != nil {
				t.Fatal(err)
			}
			live := gatewayclient.New(("http://" + liveForward.Addr()), gatewayclient.WithTimeout(15*time.Second))

			defer func() {
				if liveForward != nil {
					liveForward.Close()
				}
			}()
			{
				var response traffic.Response
				var responseError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					response, responseError = live.Chat(ctx, "withdrawal-baseline")
					if responseError == nil {
						responseError = response.Verify(providerA.Identity)
					}
					return responseError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerA.Identity, err, responseError)
				}
			}
			liveForward.Close()
			liveForward = nil

			// Withdraw the entire consumer gateway, leaving no Service endpoints.

			if err := cl.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: withdrawalGatewayName, Namespace: withdrawalNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 0))}); err != nil {
				t.Fatalf("withdraw consumer gateway: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := cl.Resources().Get(ctx, withdrawalGatewayName, withdrawalNamespace, &dep); err != nil {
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

			// A transport failure (no Service endpoints) or an HTTP 5xx without
			// backend attribution demonstrates gateway unavailability.
			forward, forwardErr := portforward.Service(ctx, c.Client().RESTConfig(), withdrawalNamespace, withdrawalGatewayName, 8080)
			if forwardErr == nil {
				defer forward.Close()
				client := gatewayclient.New(("http://" + forward.Addr()), gatewayclient.WithTimeout(10*time.Second))
				response, requestErr := client.ChatCompletion(ctx, gatewayclient.ChatRequest{
					Model:    "mock-model",
					Messages: gatewayclient.User("grid-e2e failure-closed probe"),
				})
				if requestErr == nil {
					if response.StatusCode < 500 || response.StatusCode > 599 {
						t.Fatalf("gateway returned %d while withdrawn, want a transport error or HTTP 5xx", response.StatusCode)
					}
					if provider := response.Header.Get(traffic.ProviderHeader); provider != "" {
						t.Fatalf("failed response still identifies backend provider %q", provider)
					}
				}
			}

			// Restore the data plane and prove a fresh attributed request.

			if err := cl.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: withdrawalGatewayName, Namespace: withdrawalNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 1))}); err != nil {
				t.Fatalf("restore consumer gateway: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := cl.Resources().Get(ctx, withdrawalGatewayName, withdrawalNamespace, &dep); err != nil {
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

			restoredForward, err := portforward.Service(ctx, c.Client().RESTConfig(), withdrawalNamespace, withdrawalGatewayName, 8080)
			if err != nil {
				t.Fatal(err)
			}
			restored := gatewayclient.New(("http://" + restoredForward.Addr()), gatewayclient.WithTimeout(15*time.Second))

			defer restoredForward.Close()
			var overlayConfigMap corev1.ConfigMap
			if err := cl.Resources().Get(ctx, withdrawalOverlayConfigMapName, withdrawalNamespace, &overlayConfigMap); err != nil {
				t.Fatal(err)
			}
			overlay, err := grid.ParseOverlay(&overlayConfigMap)
			if err != nil {
				t.Fatalf("read restored overlay: %v", err)
			}
			{
				var lastMountedConfigError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					lastMountedConfigError = func() error {
						var stdout, stderr bytes.Buffer
						err := c.Client().Resources().ExecInDeployment(ctx, withdrawalNamespace, withdrawalGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr)
						raw := stdout.String()
						if err != nil {
							return err
						}
						var mounted grid.Overlay
						if err := json.Unmarshal([]byte(raw), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != overlay.Revision.Value {
							return fmt.Errorf("mounted revision %q, want %q", mounted.Revision.Value, overlay.Revision.Value)
						}
						return nil
					}()
					return lastMountedConfigError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("gateway mounted configuration: %v; last observation: %v", err, lastMountedConfigError)
				}
			}
			var restorationResponse traffic.Response
			var restorationResponseError error
			if err := wait.For(func(ctx context.Context) (bool, error) {
				restorationResponse, restorationResponseError = restored.Chat(ctx, "restoration")
				if restorationResponseError == nil {
					restorationResponseError = restorationResponse.Verify(providerA.Identity)
				}
				return restorationResponseError == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("gateway traffic did not converge on %q: %v; last observation: %v", providerA.Identity, err, restorationResponseError)
			}

			t.Logf("gateway restored: provider=%s mounted-revision=%s", restorationResponse.Provider, shortRevision(overlay.Revision.Value))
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
