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

// Grid deployment identifiers. The overlay the operator renders for a consumer gateway is
// a ConfigMap (data key praxis.yaml) in the gateway's namespace, labelled
// app.kubernetes.io/managed-by=grid-operator.
const (
	gridSystemNamespace = "grid-system"
	tenantNamespace     = "default"
	// consumerOverlayCM is the ConfigMap the operator renders into the tenant namespace
	// for the consumer gateway. The name is derived grid-overlay-<network>-<gateway>, not
	// the GridNetwork spec's consumerConfig.configMapName (that drives a downstream
	// consumer-side translation into Praxis config, out of scope for this slice).
	consumerOverlayCM = "grid-overlay-e2e-consumer-gateway"
	gridOperatorImage = "grid-operator"
	mockProvidersImage  = "grid-mock-providers"
	imageTag            = "e2e"
)

// gridRepoDir is the local Grid checkout holding the Helm charts (grid is a separate Rust
// repo; its charts are referenced by path for now). Override with GRID_REPO.
func gridRepoDir() string {
	if v := os.Getenv("GRID_REPO"); v != "" {
		return v
	}
	return filepath.Join(os.Getenv("HOME"), "_Dev", "grid")
}

func chart(name string) string { return filepath.Join(gridRepoDir(), "charts", name) }

// gridDeps composes the install stack for the single-site overlay-render slice: the Grid
// operator (+ its CRDs), a mock provider backend, and the Grid CRs (GridNetwork with a
// consumer-gateway overlay, GridSite, and a simulator-backed InferenceProvider). The
// operator reconciles these into the praxis-consumer-config overlay.
func gridDeps(e *config.Environment) []env.Func {
	isKind := e.ShouldCreateCluster()
	cluster := e.GetClusterName()

	return funcs.NewDeps().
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
		// The bearer-token secret the mock backend validates inbound requests against
		// (provider "a" → secret mock-credential-a, key token); the pod won't start without it.
		With(funcs.ApplyYAMLBytes([]byte(mockCredentialManifest))).
		// Mock provider backend "a" (simulator serving mock-model on :8080).
		WithHelm(funcs.HelmChart{
			Release:         "grid-mock-providers",
			Chart:           chart("grid-mock-providers"),
			Namespace:       gridSystemNamespace,
			CreateNamespace: true,
			Values: map[string]any{
				"image": map[string]any{"repository": mockProvidersImage, "tag": imageTag, "pullPolicy": "Never"},
			},
		}).
		WithDeploymentAvailable(gridSystemNamespace, "mock-inference-a", 3*time.Minute).
		// The Grid CRs that drive the overlay render.
		With(funcs.ApplyYAMLBytes([]byte(gridNetworkManifest))).
		With(funcs.ApplyYAMLBytes([]byte(gridSiteManifest))).
		With(funcs.ApplyYAMLBytes([]byte(inferenceProviderManifest))).
		Build()
}

// mockCredentialManifest is the bearer token the mock backend expects (its chart wires
// MOCK_EXPECTED_BEARER_TOKEN from this secret's `token` key).
var mockCredentialManifest = fmt.Sprintf(`
apiVersion: v1
kind: Secret
metadata:
  name: mock-credential-a
  namespace: %s
type: Opaque
stringData:
  token: mock-token
`, gridSystemNamespace)

// gridNetworkManifest declares a single-site network whose consumer gateway overlay is
// rendered into praxis-consumer-config in the tenant namespace.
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

// gridSiteManifest links a site to the network and carries the label the InferenceProvider
// selects on.
const gridSiteManifest = `
apiVersion: grid.praxis-proxy.io/v1alpha1
kind: GridSite
metadata:
  name: e2e
  labels:
    grid.praxis-proxy.io/site: e2e
spec:
  gridNetworkRef: e2e
  region: us-west-2
  zone: us-west-2a
`

// inferenceProviderManifest points at the mock backend so the operator's health check
// includes it as an overlay candidate.
var inferenceProviderManifest = fmt.Sprintf(`
apiVersion: grid.praxis-proxy.io/v1alpha1
kind: InferenceProvider
metadata:
  name: mock-a
spec:
  gridNetworkRef: e2e
  providerKind: simulator
  backendKind: local_model
  endpoint: http://mock-inference-a.%s.svc.cluster.local:8080
  models:
    - name: mock-model
      capabilities: ["text_generation"]
      contextWindow: 4096
  siteSelector:
    matchLabels:
      grid.praxis-proxy.io/site: e2e
  healthCheck:
    path: /health
    interval: "10s"
    timeout: "5s"
`, gridSystemNamespace)
