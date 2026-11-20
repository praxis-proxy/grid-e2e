//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/e2e-framework/klient"

	"github.com/praxis-proxy/dockyard/funcs"
)

// inferenceProviderGVK identifies the Grid InferenceProvider CRD (no Go type → unstructured).
var inferenceProviderGVK = schema.GroupVersionKind{
	Group:   "grid.praxis-proxy.io",
	Version: "v1alpha1",
	Kind:    "InferenceProvider",
}

// bothProvidersUnavailable waits until every provider's InferenceProvider status.phase reports
// Unavailable — the operator-observed effect of withdrawing their backends.
func bothProvidersUnavailable(ctx context.Context, t *testing.T, c klient.Client) error {
	t.Helper()
	return funcs.Poll(ctx, 2*time.Minute, 3*time.Second, "providers Unavailable", func(ctx context.Context) (bool, error) {
		for _, p := range providers {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(inferenceProviderGVK)
			if err := c.Resources().Get(ctx, providerCRName(p), "", u); err != nil {
				return false, nil
			}
			phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
			if phase != "Unavailable" {
				return false, nil
			}
		}
		return true, nil
	})
}

// mockContainer is the container name the grid-mock-providers chart gives every backend pod.
const mockContainer = "mock-inference"

// setQueueDepth updates a provider's exported queue-depth metric by patching MOCK_QUEUE_DEPTH
// on its Deployment and waiting for the roll to complete. The mock reads the env only at
// startup, so this rolls the pod; the brief health flip also nudges the operator to
// re-scrape and re-render. Higher depth → lower score → lower rank.
func setQueueDepth(ctx context.Context, c klient.Client, p mockProvider, depth string) error {
	var dep appsv1.Deployment
	if err := c.Resources().Get(ctx, deploymentName(p), gridSystemNamespace, &dep); err != nil {
		return fmt.Errorf("get deployment %s: %w", deploymentName(p), err)
	}
	if err := setContainerEnv(&dep, mockContainer, "MOCK_QUEUE_DEPTH", depth); err != nil {
		return err
	}
	if err := c.Resources().Update(ctx, &dep); err != nil {
		return fmt.Errorf("update deployment %s: %w", deploymentName(p), err)
	}
	return waitRollout(ctx, c, deploymentName(p), 2*time.Minute)
}

// scaleProvider sets a provider's replica count and waits for the Deployment to settle. Scale
// to 0 withdraws the backend (health checks fail → the operator excludes it); scale back to 1
// restores it.
func scaleProvider(ctx context.Context, c klient.Client, p mockProvider, replicas int32) error {
	var dep appsv1.Deployment
	if err := c.Resources().Get(ctx, deploymentName(p), gridSystemNamespace, &dep); err != nil {
		return fmt.Errorf("get deployment %s: %w", deploymentName(p), err)
	}
	dep.Spec.Replicas = &replicas
	if err := c.Resources().Update(ctx, &dep); err != nil {
		return fmt.Errorf("scale deployment %s: %w", deploymentName(p), err)
	}
	return waitRollout(ctx, c, deploymentName(p), 2*time.Minute)
}

// setContainerEnv upserts an env var on the named container of a Deployment's pod template.
func setContainerEnv(dep *appsv1.Deployment, container, name, value string) error {
	cs := dep.Spec.Template.Spec.Containers
	for i := range cs {
		if cs[i].Name != container {
			continue
		}
		for j := range cs[i].Env {
			if cs[i].Env[j].Name == name {
				cs[i].Env[j].Value = value
				cs[i].Env[j].ValueFrom = nil
				return nil
			}
		}
		cs[i].Env = append(cs[i].Env, corev1.EnvVar{Name: name, Value: value})
		return nil
	}
	return fmt.Errorf("container %q not found in deployment %s", container, dep.Name)
}

// waitRollout blocks until a Deployment has observed its latest spec and all desired replicas
// are updated and available (or, for a scale-to-zero, until no replicas remain).
func waitRollout(ctx context.Context, c klient.Client, name string, timeout time.Duration) error {
	return funcs.Poll(ctx, timeout, 3*time.Second, "deployment "+name+" rollout", func(ctx context.Context) (bool, error) {
		var dep appsv1.Deployment
		if err := c.Resources().Get(ctx, name, gridSystemNamespace, &dep); err != nil {
			return false, err
		}
		if dep.Status.ObservedGeneration < dep.Generation {
			return false, nil
		}
		want := int32(1)
		if dep.Spec.Replicas != nil {
			want = *dep.Spec.Replicas
		}
		return dep.Status.UpdatedReplicas == want &&
			dep.Status.AvailableReplicas == want &&
			dep.Status.Replicas == want, nil
	})
}

// restoreBaseline returns every provider to its install-time queue depth and a single replica.
// Stages register this in t.Cleanup so they run order-independently against shared state.
func restoreBaseline(ctx context.Context, c klient.Client) error {
	for _, p := range providers {
		if err := scaleProvider(ctx, c, p, 1); err != nil {
			return err
		}
		if err := setQueueDepth(ctx, c, p, p.baselineQueue); err != nil {
			return err
		}
	}
	return nil
}
