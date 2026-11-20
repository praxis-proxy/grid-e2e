//go:build e2e

package e2e

import (
	"context"
	"os"
	"testing"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/e2e-framework/klient/conf"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
)

// environment is the shared suite configuration. Tests reference it via
// environment.Test(t, feature); register extra suites in a test file's init().
var environment = config.NewEnvironmentFromFlags()

func TestMain(m *testing.M) {
	log.SetLogger(klog.NewKlogr())

	cfg, err := envconf.NewFromFlags()
	if err != nil {
		panic(err)
	}

	// The base suite every Feature inherits.
	environment.AddDefaultTestSuite(
		config.WithLabelsToSelect(features.Labels{
			config.LabelTestSuite: []string{config.TestSuiteDefault},
		}),
	)

	var setup, finish []env.Func

	// kind lane (-create-cluster=true) vs existing-cluster lane (-create-cluster=false).
	if environment.ShouldCreateCluster() {
		setup = append(setup, environment.CreateClusterFunc())
		if environment.ShouldDestroyCluster() {
			finish = append(finish, environment.DestroyClusterFunc())
		}
	} else {
		cfg.WithKubeconfigFile(conf.ResolveKubeConfigFile())
	}

	cfg.WithLabels(environment.EnrichLabels(cfg.Labels()))
	environment.SetEnvironment(env.NewWithConfig(cfg))

	// TODO(grid): compose the dependency stack once the Grid fixtures land, e.g.
	//   setup = append(setup, funcs.NewDeps().
	//       WithGatewayAPI(...).
	//       WithHelm(funcs.HelmChart{/* grid-operator */}).
	//       WithManifest("manifests/grid-site.yaml").
	//       WithManifest("manifests/mock-providers.yaml").
	//       Build()...)

	// Suite-specific setup (conditional installs for a selected suite).
	setup = append(setup, environment.GetSelectedSuiteAdditionalEnvSetup()...)

	// Enforce that every Feature declares the suite it belongs to (Crossplane does
	// the same) — keeps suite filtering honest.
	environment.BeforeEachFeature(func(ctx context.Context, _ *envconf.Config, t *testing.T, feature features.Feature) (context.Context, error) {
		t.Helper()
		if _, ok := feature.Labels()[config.LabelTestSuite]; !ok {
			t.Fatalf("Feature %q is missing the required %q label", feature.Name(), config.LabelTestSuite)
		}
		return ctx, nil
	})

	environment.Setup(setup...)
	environment.Finish(finish...)
	os.Exit(environment.Run(m))
}
