//go:build e2e

package llmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/decoder"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const (
	llmdNamespace        = "grid-llmd-e2e"
	llmdNetworkName      = "grid-llmd-e2e"
	llmdSiteResourceName = "grid-llmd-e2e"
	llmdModelName        = "grid-test-model"
	llmdQueueMetric      = "llm_d_epp_average_queue_size"
	llmdGatewayName      = "grid-gateway"
	llmdIngressName      = "grid-gateway-api"
	llmdExtProcName      = "praxis-extproc"
)

var llmdPools = []string{"pool-a", "pool-b"}
var llmdPoolOracles = map[string]string{"pool-a": "pool-a-response", "pool-b": "pool-b-response"}

// TestGridLlmdRoutingQualification ports PR 189's five traffic phases:
// baseline, pressure reroute, recovery, ExtProc failure-closed, restoration.
func TestGridLlmdRoutingQualification(t *testing.T) {
	f := features.New("Grid llm-d signal-driven routing qualification").
		WithLabel("suite", llmdSuite).
		Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if !*installDeps {
				return ctx
			}
			eppImage, simulatorImage := eppPullImage, simulatorPullImage
			pullPolicy := corev1.PullIfNotPresent
			if managed {
				eppImage, simulatorImage = eppLocalImage, simulatorLocalImage
				pullPolicy = corev1.PullNever
			}
			extProcImage := os.Getenv("EXTPROC_IMAGE")
			if extProcImage == "" {
				extProcImage = "praxis-extproc:dev"
			}

			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-llmd-e2e",
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			for _, resource := range []k8s.Object{
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: "grid-llmd-e2e",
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
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/pool-rbac.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/pool-a.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-a-epp", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"image\":%q}]}}}}", "epp", eppImage))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-a-epp", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"imagePullPolicy\":%q}]}}}}", "epp", pullPolicy))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-a-simulator", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"image\":%q}]}}}}", "main", simulatorImage))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-a-simulator", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"imagePullPolicy\":%q}]}}}}", "main", pullPolicy))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := c.Client().Resources().Get(ctx, "pool-a-epp", "grid-llmd-e2e", &dep); err != nil {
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
					if err := c.Client().Resources("grid-llmd-e2e").List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := c.Client().Resources().Get(ctx, "pool-a-simulator", "grid-llmd-e2e", &dep); err != nil {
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
					if err := c.Client().Resources("grid-llmd-e2e").List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("pool-a-gateway-istio", "grid-llmd-e2e"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/pool-b.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-b-epp", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"image\":%q}]}}}}", "epp", eppImage))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-b-epp", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"imagePullPolicy\":%q}]}}}}", "epp", pullPolicy))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-b-simulator", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"image\":%q}]}}}}", "main", simulatorImage))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "pool-b-simulator", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"imagePullPolicy\":%q}]}}}}", "main", pullPolicy))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := c.Client().Resources().Get(ctx, "pool-b-epp", "grid-llmd-e2e", &dep); err != nil {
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
					if err := c.Client().Resources("grid-llmd-e2e").List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := c.Client().Resources().Get(ctx, "pool-b-simulator", "grid-llmd-e2e", &dep); err != nil {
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
					if err := c.Client().Resources("grid-llmd-e2e").List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("pool-b-gateway-istio", "grid-llmd-e2e"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			for _, resource := range []k8s.Object{
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-llmd-e2e",
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "pool-a-gateway-istio.grid-llmd-e2e.svc.cluster.local:8080",
											Cluster: "pool-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "pool-b-gateway-istio.grid-llmd-e2e.svc.cluster.local:8080",
											Cluster: "pool-b",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
									}),
									ConfigMapName: ptr.To("grid-llmd-praxis-config"),
									Enabled:       ptr.To(true),
									ListenerPort:  ptr.To(8080),
								},
								LocalSiteName: ptr.To("grid-llmd-site"),
								Name:          "grid-gateway",
								Namespace:     "grid-llmd-e2e",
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
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			for _, resource := range []k8s.Object{
				&gridv1alpha1.GridSite{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridSite"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-llmd-e2e",
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": "grid-llmd-site",
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: "grid-llmd-e2e",
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			for _, resource := range []k8s.Object{
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "pool-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						BackendKind:    "local",
						Endpoint:       "http://pool-a-gateway-istio.grid-llmd-e2e.svc.cluster.local:8080",
						GridNetworkRef: "grid-llmd-e2e",
						MetricsConfig: &gridv1alpha1.MetricsConfig{
							Path: ptr.To("/metrics"),
							SignalNames: &gridv1alpha1.SignalNames{
								QueueDepth: ptr.To("llm_d_epp_average_queue_size"),
							},
							StaleMetricsSeconds: ptr.To(20),
							Timeout:             ptr.To("2s"),
						},
						Models: ptr.To([]gridv1alpha1.Models{
							{
								Capabilities: ptr.To([]string{
									"text_generation",
								}),
								Name: "grid-test-model",
							},
						}),
						ProviderKind: "llm-d-inference-sim",
						SiteSelector: &gridv1alpha1.SiteSelector{
							MatchLabels: ptr.To(map[string]string{
								"grid.praxis-proxy.io/site": "grid-llmd-site",
							}),
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			for _, resource := range []k8s.Object{
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "pool-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						BackendKind:    "local",
						Endpoint:       "http://pool-b-gateway-istio.grid-llmd-e2e.svc.cluster.local:8080",
						GridNetworkRef: "grid-llmd-e2e",
						MetricsConfig: &gridv1alpha1.MetricsConfig{
							Path: ptr.To("/metrics"),
							SignalNames: &gridv1alpha1.SignalNames{
								QueueDepth: ptr.To("llm_d_epp_average_queue_size"),
							},
							StaleMetricsSeconds: ptr.To(20),
							Timeout:             ptr.To("2s"),
						},
						Models: ptr.To([]gridv1alpha1.Models{
							{
								Capabilities: ptr.To([]string{
									"text_generation",
								}),
								Name: "grid-test-model",
							},
						}),
						ProviderKind: "llm-d-inference-sim",
						SiteSelector: &gridv1alpha1.SiteSelector{
							MatchLabels: ptr.To(map[string]string{
								"grid.praxis-proxy.io/site": "grid-llmd-site",
							}),
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					t.Fatalf("create qualification workloads: %v", err)
				}
			}

			if _, err := envfuncs.Helm(helm.Chart{
				Release: "grid-gateway-llmd", Chart: testenv.Chart("praxis-gateway"), Namespace: "grid-llmd-e2e",
				Values: map[string]any{
					"fullnameOverride":   "grid-gateway",
					"podSecurityContext": map[string]any{"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000},
					"image":              map[string]any{"repository": testenv.GatewayImage, "tag": testenv.GatewayTag, "pullPolicy": string(pullPolicy)},
					"config":             map[string]any{"existingConfigMap": "grid-llmd-praxis-config", "key": "praxis.yaml"},
					"overlay":            map[string]any{"enabled": true, "existingConfigMap": "grid-overlay-grid-llmd-e2e-grid-gateway"},
				},
			})(ctx, c); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("grid-gateway", "grid-llmd-e2e"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/ingress.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/extproc.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "praxis-extproc", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"image\":%q}]}}}}", "praxis-extproc", extProcImage))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := c.Client().Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "praxis-extproc", Namespace: "grid-llmd-e2e"}}, k8s.Patch{PatchType: types.StrategicMergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":%q,\"imagePullPolicy\":%q}]}}}}", "praxis-extproc", pullPolicy))}); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := c.Client().Resources().Get(ctx, "praxis-extproc", "grid-llmd-e2e", &dep); err != nil {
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
					if err := c.Client().Resources("grid-llmd-e2e").List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			if err := wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("grid-gateway-api-istio", "grid-llmd-e2e"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("create qualification workloads: %v", err)
			}

			return ctx
		}).
		Assess("baseline, pressure, recovery, failure-closed, and restoration", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			client := c.Client()
			var baselineOverlay grid.RankedOverlay
			var baselineOverlayError error
			err := wait.For(conditions.New(client.Resources()).ResourceMatch(
				&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: llmdNetworkName}},
				func(object k8s.Object) bool {
					baselineOverlayError = func() error {
						network := object.(*gridv1alpha1.GridNetwork)
						if network.Status.OverlayStatus == nil {
							return fmt.Errorf("GridNetwork has no overlayStatus")
						}
						var distributed *gridv1alpha1.OverlayStatus
						for _, status := range *network.Status.OverlayStatus {
							if status.GatewayName == llmdGatewayName && status.Namespace == llmdNamespace && ptr.Deref(status.Phase, "") == "Distributed" {
								distributed = &status
								break
							}
						}
						if distributed == nil || distributed.ConfigMapName == "" || distributed.DistributedRevision == "" {
							return fmt.Errorf("no Distributed overlay for gateway %s/%s", llmdNamespace, llmdGatewayName)
						}
						var configMap corev1.ConfigMap
						if err := client.Resources().Get(ctx, distributed.ConfigMapName, llmdNamespace, &configMap); err != nil {
							return fmt.Errorf("get overlay ConfigMap %s: %w", distributed.ConfigMapName, err)
						}
						raw := configMap.Data["routing-overlay.json"]
						if raw == "" {
							return fmt.Errorf("overlay ConfigMap %s has no routing-overlay.json", distributed.ConfigMapName)
						}
						var overlay grid.RankedOverlay
						if err := json.Unmarshal([]byte(raw), &overlay); err != nil {
							return fmt.Errorf("parse routing-overlay.json: %w", err)
						}
						if overlay.Revision.Value != distributed.DistributedRevision {
							return fmt.Errorf("published overlay revision %s differs from Distributed revision %s", overlay.Revision.Value, distributed.DistributedRevision)
						}
						if overlay.Revision.Value == "" || len(overlay.Overlay.Candidates) < 2 {
							return fmt.Errorf("overlay has no revision or fewer than 2 candidates")
						}
						baselineOverlay = overlay
						return nil
					}()
					return baselineOverlayError == nil
				}), wait.WithContext(ctx), wait.WithTimeout(5*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				t.Fatalf("Grid llm-d overlay did not converge: %v; last observation: %v", err, baselineOverlayError)
			}
			baselinePool := grid.TopPool(baselineOverlay)
			pressurePool := ""
			for _, candidate := range baselineOverlay.Overlay.Candidates {
				if candidate.Cluster != baselinePool {
					pressurePool = candidate.Cluster
					break
				}
			}
			if baselinePool == "" || pressurePool == "" {
				t.Fatalf("baseline overlay does not contain two distinct pools: %+v", baselineOverlay.Overlay.Candidates)
			}
			t.Logf("baseline overlay: rank-0=%s candidates=%d revision=%.12s", baselinePool, len(baselineOverlay.Overlay.Candidates), baselineOverlay.Revision.Value)

			forward, err := portforward.Service(ctx, c.Client().RESTConfig(), llmdNamespace, llmdIngressName+"-istio", 8080)
			if err != nil {
				t.Fatalf("port-forward Grid ingress: %v", err)
			}
			defer forward.Close()
			gatewayClient := gatewayclient.New(("http://" + forward.Addr()), gatewayclient.WithTimeout(30*time.Second))

			{
				var mountedOverlayError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					mountedOverlayError = func() error {
						var stdout, stderr bytes.Buffer
						if err := c.Client().Resources().ExecInDeployment(ctx, llmdNamespace, llmdGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr); err != nil {
							return err
						}
						var mounted grid.RankedOverlay
						if err := json.Unmarshal(stdout.Bytes(), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != baselineOverlay.Revision.Value || grid.TopPool(mounted) != grid.TopPool(baselineOverlay) {
							return fmt.Errorf("gateway has revision %s (rank-0 %s), want %s (rank-0 %s)", mounted.Revision.Value, grid.TopPool(mounted), baselineOverlay.Revision.Value, grid.TopPool(baselineOverlay))
						}
						return nil
					}()
					return mountedOverlayError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("overlay delivery to serving gateway: %v; last observation: %v", err, mountedOverlayError)
				}
				t.Logf("gateway mounted Distributed revision %.12s, rank-0=%s", baselineOverlay.Revision.Value, grid.TopPool(baselineOverlay))
			}
			baseline := qualifiedRequest(ctx, t, c, gatewayClient, "baseline", baselinePool)
			t.Logf("baseline receipt: pool=%s request-id=%s", baseline.Pool, baseline.RequestID)

			baselineConfig, err := simulatorAdmin(ctx, c, baselinePool, http.MethodGet, nil)
			if err != nil {
				t.Fatalf("read baseline simulator metrics for %s: %v", baselinePool, err)
			}
			baselineMetrics, _ := baselineConfig["fake-metrics"].(map[string]any)
			if baselineMetrics == nil {
				t.Fatal("baseline simulator config has no fake-metrics")
			}
			if err := setPressure(ctx, c, baselinePool, 20); err != nil {
				t.Fatalf("apply pressure to %s: %v", baselinePool, err)
			}
			var pressured grid.RankedOverlay
			var pressuredError error
			err = wait.For(conditions.New(client.Resources()).ResourceMatch(
				&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: llmdNetworkName}},
				func(object k8s.Object) bool {
					pressuredError = func() error {
						network := object.(*gridv1alpha1.GridNetwork)
						if network.Status.OverlayStatus == nil {
							return fmt.Errorf("GridNetwork has no overlayStatus")
						}
						var distributed *gridv1alpha1.OverlayStatus
						for _, status := range *network.Status.OverlayStatus {
							if status.GatewayName == llmdGatewayName && status.Namespace == llmdNamespace && ptr.Deref(status.Phase, "") == "Distributed" {
								distributed = &status
								break
							}
						}
						if distributed == nil || distributed.ConfigMapName == "" || distributed.DistributedRevision == "" {
							return fmt.Errorf("no Distributed overlay for gateway %s/%s", llmdNamespace, llmdGatewayName)
						}
						var configMap corev1.ConfigMap
						if err := client.Resources().Get(ctx, distributed.ConfigMapName, llmdNamespace, &configMap); err != nil {
							return fmt.Errorf("get overlay ConfigMap %s: %w", distributed.ConfigMapName, err)
						}
						raw := configMap.Data["routing-overlay.json"]
						if raw == "" {
							return fmt.Errorf("overlay ConfigMap %s has no routing-overlay.json", distributed.ConfigMapName)
						}
						var overlay grid.RankedOverlay
						if err := json.Unmarshal([]byte(raw), &overlay); err != nil {
							return fmt.Errorf("parse routing-overlay.json: %w", err)
						}
						if overlay.Revision.Value != distributed.DistributedRevision {
							return fmt.Errorf("published overlay revision %s differs from Distributed revision %s", overlay.Revision.Value, distributed.DistributedRevision)
						}
						if overlay.Revision.Value == "" || len(overlay.Overlay.Candidates) < 2 {
							return fmt.Errorf("overlay has no revision or fewer than 2 candidates")
						}
						if grid.TopPool(overlay) != pressurePool || overlay.Revision.Value == baselineOverlay.Revision.Value {
							return fmt.Errorf("rank-0 is %s at revision %s, want %s at a new revision", grid.TopPool(overlay), overlay.Revision.Value, pressurePool)
						}
						pressured = overlay
						return nil
					}()
					return pressuredError == nil
				}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				t.Fatalf("overlay did not reroute under pressure: %v; last observation: %v", err, pressuredError)
			}
			{
				var mountedOverlayError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					mountedOverlayError = func() error {
						var stdout, stderr bytes.Buffer
						if err := c.Client().Resources().ExecInDeployment(ctx, llmdNamespace, llmdGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr); err != nil {
							return err
						}
						var mounted grid.RankedOverlay
						if err := json.Unmarshal(stdout.Bytes(), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != pressured.Revision.Value || grid.TopPool(mounted) != grid.TopPool(pressured) {
							return fmt.Errorf("gateway has revision %s (rank-0 %s), want %s (rank-0 %s)", mounted.Revision.Value, grid.TopPool(mounted), pressured.Revision.Value, grid.TopPool(pressured))
						}
						return nil
					}()
					return mountedOverlayError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("overlay delivery to serving gateway: %v; last observation: %v", err, mountedOverlayError)
				}
				t.Logf("gateway mounted Distributed revision %.12s, rank-0=%s", pressured.Revision.Value, grid.TopPool(pressured))
			}
			pressureReceipt := qualifiedRequest(ctx, t, c, gatewayClient, "pressure", pressurePool)
			t.Logf("pressured receipt: pool=%s request-id=%s revision=%.12s", pressureReceipt.Pool, pressureReceipt.RequestID, pressured.Revision.Value)

			if err := restoreMetrics(ctx, c, baselinePool, baselineMetrics); err != nil {
				t.Fatalf("restore simulator metrics for %s: %v", baselinePool, err)
			}
			var recovered grid.RankedOverlay
			var recoveredError error
			err = wait.For(conditions.New(client.Resources()).ResourceMatch(
				&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: llmdNetworkName}},
				func(object k8s.Object) bool {
					recoveredError = func() error {
						network := object.(*gridv1alpha1.GridNetwork)
						if network.Status.OverlayStatus == nil {
							return fmt.Errorf("GridNetwork has no overlayStatus")
						}
						var distributed *gridv1alpha1.OverlayStatus
						for _, status := range *network.Status.OverlayStatus {
							if status.GatewayName == llmdGatewayName && status.Namespace == llmdNamespace && ptr.Deref(status.Phase, "") == "Distributed" {
								distributed = &status
								break
							}
						}
						if distributed == nil || distributed.ConfigMapName == "" || distributed.DistributedRevision == "" {
							return fmt.Errorf("no Distributed overlay for gateway %s/%s", llmdNamespace, llmdGatewayName)
						}
						var configMap corev1.ConfigMap
						if err := client.Resources().Get(ctx, distributed.ConfigMapName, llmdNamespace, &configMap); err != nil {
							return fmt.Errorf("get overlay ConfigMap %s: %w", distributed.ConfigMapName, err)
						}
						raw := configMap.Data["routing-overlay.json"]
						if raw == "" {
							return fmt.Errorf("overlay ConfigMap %s has no routing-overlay.json", distributed.ConfigMapName)
						}
						var overlay grid.RankedOverlay
						if err := json.Unmarshal([]byte(raw), &overlay); err != nil {
							return fmt.Errorf("parse routing-overlay.json: %w", err)
						}
						if overlay.Revision.Value != distributed.DistributedRevision {
							return fmt.Errorf("published overlay revision %s differs from Distributed revision %s", overlay.Revision.Value, distributed.DistributedRevision)
						}
						if overlay.Revision.Value == "" || len(overlay.Overlay.Candidates) < 2 {
							return fmt.Errorf("overlay has no revision or fewer than 2 candidates")
						}
						if grid.TopPool(overlay) != baselinePool {
							return fmt.Errorf("rank-0 is still %s, want %s", grid.TopPool(overlay), baselinePool)
						}
						recovered = overlay
						return nil
					}()
					return recoveredError == nil
				}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				t.Fatalf("overlay did not recover: %v; last observation: %v", err, recoveredError)
			}
			{
				var mountedOverlayError error
				if err := wait.For(func(ctx context.Context) (bool, error) {
					mountedOverlayError = func() error {
						var stdout, stderr bytes.Buffer
						if err := c.Client().Resources().ExecInDeployment(ctx, llmdNamespace, llmdGatewayName, []string{"cat", "/etc/praxis/routing/routing-overlay.json"}, &stdout, &stderr); err != nil {
							return err
						}
						var mounted grid.RankedOverlay
						if err := json.Unmarshal(stdout.Bytes(), &mounted); err != nil {
							return err
						}
						if mounted.Revision.Value != recovered.Revision.Value || grid.TopPool(mounted) != grid.TopPool(recovered) {
							return fmt.Errorf("gateway has revision %s (rank-0 %s), want %s (rank-0 %s)", mounted.Revision.Value, grid.TopPool(mounted), recovered.Revision.Value, grid.TopPool(recovered))
						}
						return nil
					}()
					return mountedOverlayError == nil, nil
				}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate()); err != nil {
					t.Fatalf("overlay delivery to serving gateway: %v; last observation: %v", err, mountedOverlayError)
				}
				t.Logf("gateway mounted Distributed revision %.12s, rank-0=%s", recovered.Revision.Value, grid.TopPool(recovered))
			}
			recoveryReceipt := qualifiedRequest(ctx, t, c, gatewayClient, "recovery", baselinePool)
			t.Logf("recovery receipt: pool=%s request-id=%s", recoveryReceipt.Pool, recoveryReceipt.RequestID)
			if err := client.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: llmdExtProcName, Namespace: llmdNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 0))}); err != nil {
				t.Fatalf("withdraw ExtProc: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := client.Resources().Get(ctx, llmdExtProcName, llmdNamespace, &dep); err != nil {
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
					if err := client.Resources(llmdNamespace).List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("ExtProc scale-to-zero: %v", err)
			}
			failure := qualifiedRequest(ctx, t, c, gatewayClient, "failure-closed", "")
			if failure.StatusCode < 500 || failure.StatusCode > 599 {
				t.Fatalf("ExtProc failed open: status=%d body=%s", failure.StatusCode, failure.Body)
			}
			// Envoy may echo a client request ID on its own error response.
			// Independent simulator logs above establish backend absence.
			if failure.Pool != "" || failure.ExtProcMarker != "" || failure.BodyDigest != "" {
				t.Fatalf("failure response carries successful processing evidence: %+v", failure)
			}
			t.Logf("failure-closed receipt: status=%d pool=%q request-id=%q", failure.StatusCode, failure.Pool, failure.RequestID)

			if err := client.Resources().Patch(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: llmdExtProcName, Namespace: llmdNamespace}}, k8s.Patch{PatchType: types.MergePatchType, Data: []byte(fmt.Sprintf("{\"spec\":{\"replicas\":%d}}", 1))}); err != nil {
				t.Fatalf("restore ExtProc: %v", err)
			}
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var dep appsv1.Deployment
				if err := client.Resources().Get(ctx, llmdExtProcName, llmdNamespace, &dep); err != nil {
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
					if err := client.Resources(llmdNamespace).List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
						return false, err
					}
					return len(pods.Items) == 0, nil
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Fatalf("ExtProc restoration rollout: %v", err)
			}
			restoration := qualifiedRequest(ctx, t, c, gatewayClient, "restoration", baselinePool)
			t.Logf("restoration receipt: pool=%s request-id=%s", restoration.Pool, restoration.RequestID)
			t.Log("Grid llm-d qualification passed: baseline, pressure, recovery, failure-closed, restoration")
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if t.Failed() {
				t.Logf("skipping failed qualification cleanup in namespace %s", llmdNamespace)
				return ctx
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
			defer cancel()
			if err := closeGrid(cleanupCtx, c.Client()); err != nil {
				t.Errorf("natural teardown: %v", err)
				return ctx
			}
			if !*installDeps {
				return ctx
			}
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: llmdNamespace}}
			if err := c.Client().Resources().Delete(cleanupCtx, namespace); err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("natural teardown: %v", err)
				return ctx
			}
			if err := wait.For(conditions.New(c.Client().Resources()).ResourceDeleted(namespace), wait.WithContext(cleanupCtx), wait.WithTimeout(2*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
				t.Errorf("natural teardown: %v", err)
			}
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
