//go:build e2e

package llmd

import (
	"context"
	"os"
	"os/exec"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/decoder"
	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const llmdSuite = "grid-llmd"

// Pin platform-specific manifests; Kind loads them under plain local tags.
const (
	eppPullImage        = "ghcr.io/llm-d/llm-d-router-endpoint-picker@sha256:8c6b24302ed21a1c4aa6ba2306187236519a8fdc92282998b33e65c6a446c516"
	eppLocalImage       = "llm-d-router-endpoint-picker:pr189"
	simulatorPullImage  = "ghcr.io/llm-d/llm-d-inference-sim@sha256:5d90a6ffcc08694a24ce4df8202741fefb069ce0bacc6ab8251f5522888b7c2e"
	simulatorLocalImage = "llm-d-inference-sim:pr189"
)

func setupSuite() {
	isKind := managed
	extProcImage := os.Getenv("EXTPROC_IMAGE")
	if extProcImage == "" {
		extProcImage = "praxis-extproc:dev"
	}

	if *installDeps {
		environment.Setup(
			func(ctx context.Context, c *envconf.Config) (context.Context, error) {
				if err := decoder.DecodeEachFile(ctx, os.DirFS("."), "manifests/gie/*.yaml", decoder.ApplyHandler(c.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })); err != nil {
					return ctx, err
				}
				crd := &unstructured.Unstructured{}
				crd.SetAPIVersion("apiextensions.k8s.io/v1")
				crd.SetKind("CustomResourceDefinition")
				crd.SetName("inferencepools.inference.networking.k8s.io")
				return ctx, wait.For(conditions.New(c.Client().Resources()).ResourceMatch(crd, func(obj k8s.Object) bool {
					conditions, _, _ := unstructured.NestedSlice(obj.(*unstructured.Unstructured).Object, "status", "conditions")
					for _, entry := range conditions {
						condition, _ := entry.(map[string]any)
						if condition["type"] == "Established" && condition["status"] == "True" {
							return true
						}
					}
					return false
				}), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithImmediate())
			},
			envfuncs.Helm(helm.Chart{Release: "istio-base", Chart: "base", RepoURL: "https://blob.istio.io/istio-release/charts", Version: "1.28.0", Namespace: "istio-system", CreateNamespace: true, Wait: true, Timeout: 3 * time.Minute}),
			envfuncs.Helm(helm.Chart{Release: "istiod", Chart: "istiod", RepoURL: "https://blob.istio.io/istio-release/charts", Version: "1.28.0", Namespace: "istio-system", Wait: true, Timeout: 3 * time.Minute, Values: map[string]any{"meshConfig": map[string]any{"accessLogFile": "/dev/stdout"}, "pilot": map[string]any{"env": map[string]any{"ENABLE_GATEWAY_API_INFERENCE_EXTENSION": "true", "SUPPORT_GATEWAY_API_INFERENCE_EXTENSION": "true"}}}}),
		)
		if isKind {
			environment.Setup(
				func(ctx context.Context, c *envconf.Config) (context.Context, error) {
					command := exec.CommandContext(ctx, "docker", "pull", eppPullImage)
					command.Stdout, command.Stderr = os.Stdout, os.Stderr
					return ctx, command.Run()
				},
				func(ctx context.Context, c *envconf.Config) (context.Context, error) {
					command := exec.CommandContext(ctx, "docker", "tag", eppPullImage, eppLocalImage)
					command.Stdout, command.Stderr = os.Stdout, os.Stderr
					return ctx, command.Run()
				},
				envfuncs.LoadImageToCluster(cluster, eppLocalImage),
				func(ctx context.Context, c *envconf.Config) (context.Context, error) {
					command := exec.CommandContext(ctx, "docker", "pull", simulatorPullImage)
					command.Stdout, command.Stderr = os.Stdout, os.Stderr
					return ctx, command.Run()
				},
				func(ctx context.Context, c *envconf.Config) (context.Context, error) {
					command := exec.CommandContext(ctx, "docker", "tag", simulatorPullImage, simulatorLocalImage)
					command.Stdout, command.Stderr = os.Stdout, os.Stderr
					return ctx, command.Run()
				},
				envfuncs.LoadImageToCluster(cluster, simulatorLocalImage),
				envfuncs.LoadImageToCluster(cluster, extProcImage),
			)
		}
	}
}
