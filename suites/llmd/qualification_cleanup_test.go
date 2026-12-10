//go:build e2e

package llmd

import (
	"context"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
)

// closeGrid keeps the operator alive through provider withdrawal and network
// deletion, honoring any installed finalizers. Grid v0.1.1 does not install a
// network finalizer.
func closeGrid(ctx context.Context, c klient.Client) error {
	for _, pool := range llmdPools {
		if err := c.Resources().Delete(ctx, &gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: pool}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	for _, pool := range llmdPools {
		if err := wait.For(conditions.New(c.Resources()).ResourceDeleted(&gridv1alpha1.InferenceProvider{ObjectMeta: metav1.ObjectMeta{Name: pool}}), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
			return err
		}
	}
	if err := wait.For(conditions.New(c.Resources()).DeploymentAvailable("grid-operator", gridSystemNamespace), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
		return err
	}
	if err := c.Resources().Delete(ctx, &gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: llmdNetworkName}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := wait.For(conditions.New(c.Resources()).ResourceDeleted(&gridv1alpha1.GridNetwork{ObjectMeta: metav1.ObjectMeta{Name: llmdNetworkName}}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate()); err != nil {
		return err
	}
	if err := wait.For(conditions.New(c.Resources()).DeploymentAvailable("grid-operator", gridSystemNamespace), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(time.Second), wait.WithImmediate()); err != nil {
		return err
	}
	if err := c.Resources().Delete(ctx, &gridv1alpha1.GridSite{ObjectMeta: metav1.ObjectMeta{Name: llmdSiteResourceName}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return wait.For(conditions.New(c.Resources()).ResourceDeleted(&gridv1alpha1.GridSite{ObjectMeta: metav1.ObjectMeta{Name: llmdSiteResourceName}}), wait.WithContext(ctx), wait.WithTimeout(time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
}
