//go:build e2e

package gateway

import (
	"context"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/pkg/env"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	"github.com/praxis-proxy/e2e-framework/pkg/envfuncs"
	"github.com/praxis-proxy/e2e-framework/support/kind"

	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

const gatewaySuite = "gateway"

var environment env.Environment
var managed bool
var cleanupFailed bool
var cluster string
var installDeps = flag.Bool("install-deps", true, "install Grid dependencies and operator")
var keepCluster = flag.Bool("keep-cluster", false, "retain the disposable Kind cluster after the run")
var gatewayVersion = flag.String("gateway-api-version", "v1.5.1", "Gateway API CRD release")
var imageTag = testenv.ImageTag()

func TestMain(m *testing.M) {
	cfg, err := envconf.NewFromFlags()
	if err != nil {
		panic(err)
	}
	if flag.Lookup("test.list").Value.String() != "" {
		os.Exit(m.Run())
	}
	environment = env.NewWithConfig(cfg)
	managed = cfg.KubeconfigFile() == ""
	if managed && !*installDeps {
		fmt.Fprintln(os.Stderr, "-install-deps=false requires an existing cluster; pass -kubeconfig")
		os.Exit(1)
	}
	charts := []string{"grid-mock-providers", "praxis-gateway"}
	if *installDeps && os.Getenv("GRID_OPERATOR_CHART") == "" {
		charts = append(charts, "grid-operator")
	}
	if err := testenv.ValidateGridRepo(charts...); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if managed {
		cluster = envconf.RandomName("grid-gateway", 24)
		environment.Setup(envfuncs.CreateCluster(kind.NewProvider(), cluster))
	}
	if *installDeps {
		environment.Setup(testenv.SetupGridOperator(managed, cluster, imageTag, *gatewayVersion))
	}
	environment.Setup(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
		return ctx, gridv1alpha1.AddToScheme(c.Client().Resources().GetScheme())
	})
	if managed && !*keepCluster {
		environment.Finish(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			// Deletion also covers a cluster left by partially failed provisioning.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
			defer cancel()
			provider := kind.NewProvider().SetDefaults().WithName(cluster)
			if err := provider.Destroy(cleanupCtx); err != nil {
				fmt.Fprintln(os.Stderr, err)
				cleanupFailed = true
				return ctx, err
			}
			return ctx, nil
		})
	}
	code := environment.Run(m)
	if cleanupFailed {
		code = 1
	}
	os.Exit(code)
}
