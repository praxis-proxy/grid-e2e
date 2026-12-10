//go:build e2e

package readonly

import (
	"context"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/env"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/support/kind"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const readonlySuite = "readonly"

var environment env.Environment
var managed bool
var cleanupFailed bool
var cluster string
var installDeps = flag.Bool("install-deps", true, "install Grid dependencies and operator")
var keepCluster = flag.Bool("keep-cluster", false, "retain the disposable Kind cluster after the run")
var gatewayVersion = flag.String("gateway-api-version", "v1.5.1", "Gateway API CRD release")
var imageTag = testenv.ImageTag()

// Resource names shared by this suite's tests. Setup declares typed resources
// and the explicit Helm values below.
const (
	readonlyNamespace            = "grid-base"
	readonlyNetworkName          = "grid-base"
	readonlySiteName             = "grid-base"
	readonlyGatewayName          = "consumer-gateway"
	readonlyConfigMapName        = "praxis-consumer-config"
	readonlyOverlayConfigMapName = "grid-overlay-grid-base-consumer-gateway"
	readonlyQueueMetric          = "grid_demo_queue_depth"
)

var readonlyProviders = []grid.Provider{
	{Name: "a", ResourceName: "mock-a", Identity: "mock-a", BaselineQueue: "0.1"},
	{Name: "b", ResourceName: "mock-b", Identity: "mock-b", BaselineQueue: "0.2"},
}

func setupSuite() {
	started := false
	environment.Setup(
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			started = true
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-base",
						Labels: map[string]string{
							"app.kubernetes.io/part-of": "grid-e2e",
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&rbacv1.RoleBinding{
					TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "grid-operator-resources",
						Namespace: "grid-base",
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
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&corev1.Secret{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "mock-credential-a",
						Namespace: "grid-base",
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
						Namespace: "grid-base",
					},
					Type: "Opaque",
					StringData: map[string]string{
						"token": "mock-token",
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			values := map[string]any{
				"networkPolicy": map[string]any{"enabled": false},
				"providers": []any{
					map[string]any{
						"name": "a", "credentialSecret": "mock-credential-a", "credentialKey": "token",
						"env": map[string]any{"MOCK_PROVIDER_SITE": "mock-a", "MOCK_QUEUE_DEPTH": "0.1"},
					},
					map[string]any{
						"name": "b", "credentialSecret": "mock-credential-b", "credentialKey": "token",
						"env": map[string]any{"MOCK_PROVIDER_SITE": "mock-b", "MOCK_QUEUE_DEPTH": "0.2"},
					},
				},
			}
			// Use the exact mock image tag passed to the Kind image builds.
			if managed {
				values["image"] = map[string]any{"repository": testenv.MockProvidersImage, "tag": imageTag, "pullPolicy": "Never"}
			}
			return envfuncs.Helm(helm.Chart{
				Release: "providers", Chart: testenv.Chart("grid-mock-providers"),
				Namespace: "grid-base", Values: values,
			})(ctx, c)
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			return ctx, wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("mock-inference-a", "grid-base"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate())
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			return ctx, wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("mock-inference-b", "grid-base"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate())
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&gridv1alpha1.GridNetwork{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridNetwork"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-base",
					},
					Spec: gridv1alpha1.GridNetworkSpec{
						GatewayRefs: ptr.To([]gridv1alpha1.GatewayRefs{
							{
								ConsumerConfig: &gridv1alpha1.ConsumerConfig{
									ClusterEndpoints: ptr.To([]gridv1alpha1.ClusterEndpoints{
										{
											Address: "mock-inference-a.grid-base.svc.cluster.local:8080",
											Cluster: "mock-a",
											Transport: &gridv1alpha1.Transport{
												Mode: "plaintext",
											},
										},
										{
											Address: "mock-inference-b.grid-base.svc.cluster.local:8080",
											Cluster: "mock-b",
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
								Namespace: "grid-base",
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
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&gridv1alpha1.GridSite{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "GridSite"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "grid-base",
						Labels: map[string]string{
							"grid.praxis-proxy.io/site": "grid-base",
						},
					},
					Spec: gridv1alpha1.GridSiteSpec{
						GridNetworkRef: "grid-base",
						Region:         ptr.To("us-west-2"),
						Zone:           ptr.To("us-west-2a"),
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "mock-a",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-a",
								Namespace: "grid-base",
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-a.grid-base.svc.cluster.local:8080",
						GridNetworkRef: "grid-base",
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
								"grid.praxis-proxy.io/site": "grid-base",
							}),
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					return ctx, err
				}
			}
			return ctx, nil
		},
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			for _, resource := range []k8s.Object{
				&gridv1alpha1.InferenceProvider{
					TypeMeta: metav1.TypeMeta{APIVersion: "grid.praxis-proxy.io/v1alpha1", Kind: "InferenceProvider"},
					ObjectMeta: metav1.ObjectMeta{
						Name: "mock-b",
					},
					Spec: gridv1alpha1.InferenceProviderSpec{
						Auth: &gridv1alpha1.Auth{
							SecretRef: &gridv1alpha1.SecretRef{
								Key:       ptr.To("token"),
								Name:      "mock-credential-b",
								Namespace: "grid-base",
							},
							Strategy: "bearer_token",
						},
						BackendKind:    "local_model",
						Endpoint:       "http://mock-inference-b.grid-base.svc.cluster.local:8080",
						GridNetworkRef: "grid-base",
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
								"grid.praxis-proxy.io/site": "grid-base",
							}),
						},
					},
				},
			} {
				if err := c.Client().Resources().Create(ctx, resource); err != nil {
					return ctx, err
				}
			}
			return ctx, nil
		},
	)
	environment.Setup(
		envfuncs.Helm(helm.Chart{
			Release: "consumer-gateway", Chart: testenv.Chart("praxis-gateway"), Namespace: "grid-base",
			Values: map[string]any{
				"fullnameOverride":   "consumer-gateway",
				"podSecurityContext": map[string]any{"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000},
				"image":              map[string]any{"repository": testenv.GatewayImage, "tag": testenv.GatewayTag, "pullPolicy": "IfNotPresent"},
				"config":             map[string]any{"existingConfigMap": "praxis-consumer-config", "key": "praxis.yaml"},
				"overlay":            map[string]any{"enabled": true, "existingConfigMap": "grid-overlay-grid-base-consumer-gateway"},
				"credentials": []any{
					map[string]any{"name": "mock-credential-a", "mountPath": "/run/secrets/grid-credentials/mock-credential-a", "optional": false},
					map[string]any{"name": "mock-credential-b", "mountPath": "/run/secrets/grid-credentials/mock-credential-b", "optional": false},
				},
			},
		}),
		func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			return ctx, wait.For(conditions.New(c.Client().Resources()).DeploymentAvailable("consumer-gateway", "grid-base"), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate())
		},
	)
	environment.Finish(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
		if !started {
			return ctx, nil
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 7*time.Minute)
		defer cancel()
		err := grid.Remove(cleanupCtx, c.Client(), readonlyNamespace, readonlyNetworkName, readonlySiteName, readonlyProviders[0].ResourceName, readonlyProviders[1].ResourceName)
		if err != nil {
			cleanupFailed = true
			fmt.Fprintln(os.Stderr, "topology cleanup:", err)
		}
		return ctx, err
	})
}

func TestMain(m *testing.M) {
	cfg, err := envconf.NewFromFlags()
	if err != nil {
		panic(err)
	}
	if flag.Lookup("test.list").Value.String() != "" {
		os.Exit(m.Run())
	}
	environment = env.NewWithConfig(cfg)
	managed = cfg.KubeconfigFile() == ""
	if managed && !*installDeps {
		fmt.Fprintln(os.Stderr, "-install-deps=false requires an existing cluster; pass -kubeconfig")
		os.Exit(1)
	}
	charts := []string{"grid-mock-providers", "praxis-gateway"}
	if *installDeps && os.Getenv("GRID_OPERATOR_CHART") == "" {
		charts = append(charts, "grid-operator")
	}
	if err := testenv.ValidateGridRepo(charts...); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if managed {
		cluster = envconf.RandomName("grid-readonly", 24)
		environment.Setup(envfuncs.CreateCluster(kind.NewProvider(), cluster))
	}
	if *installDeps {
		environment.Setup(testenv.SetupGridOperator(managed, cluster, imageTag, *gatewayVersion))
	}
	environment.Setup(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
		return ctx, gridv1alpha1.AddToScheme(c.Client().Resources().GetScheme())
	})
	setupSuite()
	if managed && !*keepCluster {
		environment.Finish(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			// Deletion also covers a cluster left by partially failed provisioning.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
			defer cancel()
			provider := kind.NewProvider().SetDefaults().WithName(cluster)
			if err := provider.Destroy(cleanupCtx); err != nil {
				fmt.Fprintln(os.Stderr, err)
				cleanupFailed = true
				return ctx, err
			}
			return ctx, nil
		})
	}
	code := environment.Run(m)
	if cleanupFailed {
		code = 1
	}
	os.Exit(code)
}
