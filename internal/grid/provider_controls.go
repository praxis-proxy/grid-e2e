//go:build e2e

package grid

import (
	"context"
	"fmt"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient"
	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
)

// mockContainer is the container name the grid-mock-providers chart gives every backend pod.
const mockContainer = "mock-inference"

// SetQueueDepth updates a provider's exported queue-depth metric by patching MOCK_QUEUE_DEPTH
// on its Deployment and waiting for the roll to complete. The mock reads the env only at
// startup, so this rolls the pod. The operator watches InferenceProviders rather than their
// backing Deployments, so each lever also touches the provider CR to force a reconcile and
// metrics re-scrape. Higher depth → lower score → lower rank.
func SetQueueDepth(ctx context.Context, c klient.Client, namespace string, p Provider, depth string) error {
	var dep appsv1.Deployment
	if err := c.Resources().Get(ctx, p.DeploymentName(), namespace, &dep); err != nil {
		return fmt.Errorf("get deployment %s: %w", p.DeploymentName(), err)
	}
	if err := setContainerEnv(&dep, mockContainer, "MOCK_QUEUE_DEPTH", depth); err != nil {
		return err
	}
	if err := c.Resources().Update(ctx, &dep); err != nil {
		return fmt.Errorf("update deployment %s: %w", p.DeploymentName(), err)
	}
	if err := wait.For(conditions.New(c.Resources()).ResourceMatch(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: p.DeploymentName(), Namespace: namespace}}, func(object k8s.Object) bool {
		dep := object.(*appsv1.Deployment)
		desired := int32(1)
		if dep.Spec.Replicas != nil {
			desired = *dep.Spec.Replicas
		}
		if dep.Status.ObservedGeneration < dep.Generation || dep.Status.UpdatedReplicas != desired || dep.Status.Replicas != desired || dep.Status.AvailableReplicas != desired {
			return false
		}
		return true
	}), wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
		return err
	}
	return TouchProvider(ctx, c, p)
}

// TouchProvider updates a test-owned annotation to trigger the operator's InferenceProvider
// watch. Deployment-level health and metric changes otherwise do not reliably cause a Grid
// reconcile in the current operator.
func TouchProvider(ctx context.Context, c klient.Client, p Provider) error {
	u := &gridv1alpha1.InferenceProvider{}
	if err := c.Resources().Get(ctx, p.ResourceName, "", u); err != nil {
		return fmt.Errorf("get InferenceProvider %s: %w", p.ResourceName, err)
	}
	annotations := u.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations["grid-e2e.praxis-proxy.io/last-lever-change"] = time.Now().UTC().Format(time.RFC3339Nano)
	u.SetAnnotations(annotations)
	if err := c.Resources().Update(ctx, u); err != nil {
		return fmt.Errorf("touch InferenceProvider %s: %w", p.ResourceName, err)
	}
	return nil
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
