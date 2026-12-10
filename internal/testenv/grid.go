//go:build e2e

package testenv

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/decoder"
	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/env"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/third_party/helm"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// SetupGridOperator installs the API and operator used by every Grid suite.
// Each test package calls this once, after its cluster has been provisioned.
func SetupGridOperator(managed bool, cluster, imageTag, gatewayVersion string) env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		url := fmt.Sprintf("https://github.com/kubernetes-sigs/gateway-api/releases/download/%s/standard-install.yaml", gatewayVersion)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return ctx, err
		}
		response, err := (&http.Client{Timeout: time.Minute}).Do(request)
		if err != nil {
			return ctx, err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return ctx, fmt.Errorf("Gateway API manifests: %s", response.Status)
		}
		var crds []k8s.Object
		apply := decoder.ApplyHandler(cfg.Client().Resources(), func(options *metav1.PatchOptions) { options.FieldManager = "grid-e2e" })
		if err := decoder.DecodeEach(ctx, response.Body, func(ctx context.Context, obj k8s.Object) error {
			if err := apply(ctx, obj); err != nil {
				return err
			}
			if obj.GetObjectKind().GroupVersionKind().Kind == "CustomResourceDefinition" {
				crd := &unstructured.Unstructured{}
				crd.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
				crd.SetName(obj.GetName())
				crds = append(crds, crd)
			}
			return nil
		}); err != nil {
			return ctx, err
		}
		for _, crd := range crds {
			if err := wait.For(conditions.New(cfg.Client().Resources()).ResourceMatch(crd, func(obj k8s.Object) bool {
				raw := obj.(*unstructured.Unstructured)
				entries, _, _ := unstructured.NestedSlice(raw.Object, "status", "conditions")
				for _, entry := range entries {
					condition, _ := entry.(map[string]any)
					if condition["type"] == "Established" && condition["status"] == "True" {
						return true
					}
				}
				return false
			}), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithImmediate()); err != nil {
				return ctx, fmt.Errorf("establish %s: %w", crd.GetName(), err)
			}
		}
		chart := os.Getenv("GRID_OPERATOR_CHART")
		if chart == "" {
			chart = Chart("grid-operator")
		}
		values := map[string]any{"fullnameOverride": "grid-operator"}
		if managed {
			for _, build := range []struct{ file, image string }{
				{"deploy/operator/Containerfile", OperatorImage + ":" + imageTag},
				{"mock-providers/Containerfile", MockProvidersImage + ":" + imageTag},
			} {
				command := exec.CommandContext(ctx, "docker", "build", "-f", filepath.Join(os.Getenv("GRID_REPO"), build.file), "-t", build.image, os.Getenv("GRID_REPO"))
				command.Stdout, command.Stderr = os.Stdout, os.Stderr
				if err := command.Run(); err != nil {
					return ctx, fmt.Errorf("build %s: %w", build.image, err)
				}
				if _, err := envfuncs.LoadImageToCluster(cluster, build.image)(ctx, cfg); err != nil {
					return ctx, err
				}
			}
			command := exec.CommandContext(ctx, "docker", "pull", GatewayImage+":"+GatewayTag)
			command.Stdout, command.Stderr = os.Stdout, os.Stderr
			if err := command.Run(); err != nil {
				return ctx, err
			}
			if _, err := envfuncs.LoadImageToCluster(cluster, GatewayImage+":"+GatewayTag)(ctx, cfg); err != nil {
				return ctx, err
			}
			values["image"] = map[string]any{"repository": OperatorImage, "tag": imageTag, "pullPolicy": "Never"}
		}
		if _, err := envfuncs.Helm(helm.Chart{Release: "grid-operator", Chart: chart, Version: os.Getenv("GRID_OPERATOR_CHART_VERSION"), Namespace: SystemNamespace, CreateNamespace: true, Values: values})(ctx, cfg); err != nil {
			return ctx, err
		}
		return ctx, wait.For(conditions.New(cfg.Client().Resources()).DeploymentAvailable("grid-operator", SystemNamespace), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithImmediate())
	}
}
