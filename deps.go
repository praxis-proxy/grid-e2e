//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"sigs.k8s.io/e2e-framework/pkg/env"

	"github.com/praxis-proxy/dockyard/config"
	"github.com/praxis-proxy/dockyard/funcs"
)

// Grid deployment identifiers.
const (
	gridSystemNamespace = "grid-system"
	tenantNamespace     = "default"
	// consumerOverlayCM is the ConfigMap the operator renders into the tenant namespace
	// for the consumer gateway. The name is derived grid-overlay-<network>-<gateway>, not
	// the GridNetwork spec's consumerConfig.configMapName (that drives a downstream
	// consumer-side translation into Praxis config, out of scope for this suite).
	consumerOverlayCM = "grid-overlay-e2e-consumer-gateway"

	gridOperatorImage  = "grid-operator"
	mockProvidersImage = "grid-mock-providers"
	imageTag           = "e2e"

	// siteName labels the GridSite and is matched by each InferenceProvider's siteSelector.
	siteName = "e2e"

	// queueMetric is the Prometheus gauge the mock backend exports at /metrics
	// (grid_demo_queue_depth <0.0-1.0>, driven by env MOCK_QUEUE_DEPTH). The operator
	// scrapes it and scores candidates: higher queue depth → lower score → lower rank.
	queueMetric = "grid_demo_queue_depth"
)

// mockProvider is one simulator-backed candidate. The two providers share a site and model
// so the overlay orders them purely by scraped queue depth — the reroute lever.
type mockProvider struct {
	name          string // suffix: deployment mock-inference-<name>, InferenceProvider mock-<name>
	baselineQueue string // MOCK_QUEUE_DEPTH at install (normalised 0.0-1.0)
}

// providers are the backends the suite drives. Baseline queues are staggered so mock-a
// deterministically outranks mock-b before any pressure is applied.
var providers = []mockProvider{
	{name: "a", baselineQueue: "0.1"},
	{name: "b", baselineQueue: "0.2"},
}

func deploymentName(p mockProvider) string { return "mock-inference-" + p.name }
func providerCRName(p mockProvider) string { return "mock-" + p.name }

// gridRepoDir is the local Grid checkout holding the Helm charts (grid is a separate Rust
// repo; its charts are referenced by path for now). Override with GRID_REPO.
func gridRepoDir() string {
	if v := os.Getenv("GRID_REPO"); v != "" {
		return v
	}
	return filepath.Join(os.Getenv("HOME"), "_Dev", "grid")
}

func chart(name string) string { return filepath.Join(gridRepoDir(), "charts", name) }

// gridDeps composes the install stack: the Grid operator (+ its CRDs), two mock provider
// backends, and the Grid CRs (GridNetwork with a consumer-gateway overlay, GridSite, and a
// metrics-scraped InferenceProvider per backend). The operator reconciles these into the
// routing-overlay ConfigMap the qualification stages then drive.
func gridDeps(e *config.Environment) []env.Func {
	isKind := e.ShouldCreateCluster()
	cluster := e.GetClusterName()

	d := funcs.NewDeps().
		// Gateway API CRDs (Grid references Gateway/HTTPRoute).
		WithGatewayAPI(funcs.GatewayAPIVersion(e.GatewayAPIVersion())).
		// Load the locally-built Grid images into kind (no-op on an existing cluster).
		WithImage(cluster, gridOperatorImage+":"+imageTag, isKind).
		WithImage(cluster, mockProvidersImage+":"+imageTag, isKind).
		// Grid operator (Helm auto-installs its crds/ on first install).
		WithHelm(funcs.HelmChart{
			Release:         "grid-operator",
			Chart:           chart("grid-operator"),
			Namespace:       gridSystemNamespace,
			CreateNamespace: true,
			Values: map[string]any{
				"image": map[string]any{"repository": gridOperatorImage, "tag": imageTag, "pullPolicy": "Never"},
				// The operator writes the consumer overlay ConfigMap into the tenant
				// namespace; the chart only binds its resources ClusterRole into the
				// release namespace plus this list, so grant the tenant namespace too.
				"resourceNamespaces": []any{tenantNamespace},
			},
		}).
		WithDeploymentAvailable(gridSystemNamespace, "grid-operator", 3*time.Minute).
		// Per-provider bearer-token secrets the mock backends validate inbound requests
		// against (the pods won't start without them).
		With(funcs.ApplyYAMLBytes([]byte(credentialManifests()))).
		// Both mock backends in a single release (chart fans out over .providers).
		WithHelm(funcs.HelmChart{
			Release:         "grid-mock-providers",
			Chart:           chart("grid-mock-providers"),
			Namespace:       gridSystemNamespace,
			CreateNamespace: true,
			Values: map[string]any{
				"image":     map[string]any{"repository": mockProvidersImage, "tag": imageTag, "pullPolicy": "Never"},
				"providers": providerValues(),
			},
		})

	for _, p := range providers {
		d = d.WithDeploymentAvailable(gridSystemNamespace, deploymentName(p), 3*time.Minute)
	}

	// The Grid CRs that drive the overlay render.
	d = d.
		With(funcs.ApplyYAMLBytes([]byte(gridNetworkManifest))).
		With(funcs.ApplyYAMLBytes([]byte(gridSiteManifest)))
	for _, p := range providers {
		d = d.With(funcs.ApplyYAMLBytes([]byte(inferenceProviderManifest(p))))
	}
	return d.Build()
}

// providerValues renders the grid-mock-providers chart's .providers list: each backend gets
// its credential secret and its baseline queue depth (+ site) via env.
func providerValues() []any {
	out := make([]any, 0, len(providers))
	for _, p := range providers {
		out = append(out, map[string]any{
			"name":             p.name,
			"credentialSecret": "mock-credential-" + p.name,
			"credentialKey":    "token",
			"env": map[string]any{
				"MOCK_PROVIDER_SITE": siteName,
				"MOCK_QUEUE_DEPTH":   p.baselineQueue,
			},
		})
	}
	return out
}

// credentialManifests is the bearer token each mock backend expects (its chart wires
// MOCK_EXPECTED_BEARER_TOKEN from this secret's `token` key).
func credentialManifests() string {
	out := ""
	for _, p := range providers {
		out += fmt.Sprintf(`
---
apiVersion: v1
kind: Secret
metadata:
  name: mock-credential-%s
  namespace: %s
type: Opaque
stringData:
  token: mock-token
`, p.name, gridSystemNamespace)
	}
	return out
}

// gridNetworkManifest declares a single-site network whose consumer gateway overlay is
// rendered into the overlay ConfigMap in the tenant namespace.
var gridNetworkManifest = fmt.Sprintf(`
apiVersion: grid.praxis-proxy.io/v1alpha1
kind: GridNetwork
metadata:
  name: e2e
spec:
  gridId: ""
  region: us-west-2
  zone: us-west-2a
  swim:
    probeInterval: "5s"
    suspicionTimeout: "10s"
    gossipNodes: 3
  gatewayRefs:
    - name: consumer-gateway
      namespace: %s
      consumerConfig:
        enabled: true
        configMapName: %s
        listenerPort: 8080
        credentialMountBase: /run/secrets/grid-credentials
        tlsCertMountPath: /etc/praxis/tls
        clusterEndpoints: []
  tls:
    caSecretRef: null
    siteSecretRef: null
    swimKeyRef: null
`, tenantNamespace, consumerOverlayCM)

// gridSiteManifest links a site to the network and carries the label each InferenceProvider
// selects on.
var gridSiteManifest = fmt.Sprintf(`
apiVersion: grid.praxis-proxy.io/v1alpha1
kind: GridSite
metadata:
  name: e2e
  labels:
    grid.praxis-proxy.io/site: %s
spec:
  gridNetworkRef: e2e
  region: us-west-2
  zone: us-west-2a
`, siteName)

// inferenceProviderManifest points at a mock backend and wires metrics scraping so the
// operator scores it on the queue-depth gauge — the signal the reroute/recovery stages move.
func inferenceProviderManifest(p mockProvider) string {
	return fmt.Sprintf(`
apiVersion: grid.praxis-proxy.io/v1alpha1
kind: InferenceProvider
metadata:
  name: %s
spec:
  gridNetworkRef: e2e
  providerKind: simulator
  backendKind: local_model
  endpoint: http://%s.%s.svc.cluster.local:8080
  models:
    - name: mock-model
      capabilities: ["text_generation"]
      contextWindow: 4096
  siteSelector:
    matchLabels:
      grid.praxis-proxy.io/site: %s
  healthCheck:
    path: /health
    interval: "10s"
    timeout: "5s"
  metricsConfig:
    path: /metrics
    signalNames:
      queueDepth: %s
`, providerCRName(p), deploymentName(p), gridSystemNamespace, siteName, queueMetric)
}
