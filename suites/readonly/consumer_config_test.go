//go:build e2e

package readonly

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/k8s"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/klient/wait/conditions"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/features"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/praxis-proxy/grid-e2e/internal/grid"
)

func TestGridRendersConsumerPraxisConfig(t *testing.T) {
	t.Parallel()
	f := features.New("Grid renders consumer config from declared providers").
		WithLabel("suite", readonlySuite).
		Assess("the generated config routes candidates and references mounted credentials", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var config grid.PraxisConfig
			var raw string
			var configError error
			err := wait.For(conditions.New(c.Client().Resources()).ResourceMatch(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: readonlyConfigMapName, Namespace: readonlyNamespace}}, func(object k8s.Object) bool {
				config, raw, configError = grid.ParseConsumerConfig(object.(*corev1.ConfigMap))
				if configError != nil {
					return false
				}
				configError = func(actual grid.PraxisConfig) error {
					if len(actual.Listeners) != 1 || actual.Listeners[0].Address != "0.0.0.0:8080" {
						return fmt.Errorf("listener = %+v, want 0.0.0.0:8080", actual.Listeners)
					}
					wantOrder := []string{readonlyProviders[0].ResourceName, readonlyProviders[1].ResourceName}
					if !slices.Equal(actual.CandidateClusters(), wantOrder) {
						return fmt.Errorf("candidates = %v, want %v", actual.CandidateClusters(), wantOrder)
					}
					lb, err := actual.FilterByName("load_balancer")
					if err != nil {
						return err
					}
					if len(lb.Clusters) != 2 {
						return fmt.Errorf("clusters = %d, want 2", len(lb.Clusters))
					}
					credentials, err := actual.FilterByName("credential_inject")
					if err != nil {
						return err
					}
					if len(credentials.Credentials) != 2 {
						return fmt.Errorf("credential references = %d, want 2", len(credentials.Credentials))
					}
					return nil
				}(config)
				return configError == nil
			}), wait.WithContext(ctx), wait.WithTimeout(3*time.Minute), wait.WithInterval(3*time.Second), wait.WithImmediate())
			if err != nil {
				err = fmt.Errorf("%s: %w; last observation: %v", "consumer Praxis config", err, configError)
				t.Fatalf("consumer config did not converge: %v", err)
			}
			if strings.Contains(raw, "mock-token") {
				t.Fatal("consumer config contains bearer-token bytes")
			}
			credentials, err := config.FilterByName("credential_inject")
			if err != nil {
				t.Fatalf("credential filter missing: %v", err)
			}
			for _, credential := range credentials.Credentials {
				if credential.Strategy != "bearer_token" || credential.Key != "token" {
					t.Fatalf("unexpected credential reference: %+v", credential)
				}
				matched := false
				for _, p := range readonlyProviders {
					if credential.Name == p.CredentialName() && credential.Namespace == readonlyNamespace && credential.File == "/run/secrets/grid-credentials/"+p.CredentialName()+"/token" {
						matched = true
					}
				}
				if !matched {
					t.Fatalf("credential is not file-backed: %+v", credential)
				}
			}
			loadBalancer, err := config.FilterByName("load_balancer")
			if err != nil {
				t.Fatalf("load balancer filter missing: %v", err)
			}
			for _, cluster := range loadBalancer.Clusters {
				matched := false
				for _, p := range readonlyProviders {
					want := p.DeploymentName() + "." + readonlyNamespace + ".svc.cluster.local:8080"
					if cluster.Name == p.ResourceName && slices.Equal(cluster.Endpoints, []string{want}) {
						matched = true
					}
				}
				if !matched {
					t.Fatalf("cluster %q has unexpected endpoints %+v", cluster.Name, cluster.Endpoints)
				}
			}
			t.Logf("consumer config candidates=%v clusters=%d credential_files=%d", config.CandidateClusters(), len(loadBalancer.Clusters), len(credentials.Credentials))
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
