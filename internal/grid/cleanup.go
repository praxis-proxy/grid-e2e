//go:build e2e

package grid

import (
	"context"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient"
	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
)

// Remove withdraws providers before their network, then removes the site and
// namespace. It honors finalizers and tolerates resources already deleted by a test.
func Remove(ctx context.Context, client klient.Client, namespace, networkName, siteName string, providerNames ...string) error {
	providers := make([]k8s.Object, 0, len(providerNames))
	for _, provider := range providerNames {
		object := &gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: provider}}
		if err := client.Resources().Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		providers = append(providers, object)
	}
	for _, provider := range providers {
		if err := wait.For(conditions.New(client.Resources()).ResourceDeleted(provider), wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
			return err
		}
	}
	for _, stage := range []struct {
		object  k8s.Object
		timeout time.Duration
	}{
		{&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: networkName}}, 3 * time.Minute},
		{&gridv1alpha1.GridSite{ObjectMeta: metav1.ObjectMeta{Name: siteName}}, 2 * time.Minute},
		{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, 2 * time.Minute},
	} {
		if err := client.Resources().Delete(ctx, stage.object); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err := wait.For(conditions.New(client.Resources()).ResourceDeleted(stage.object), wait.WithContext(ctx), wait.WithTimeout(stage.timeout), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
			return err
		}
	}
	return nil
}
