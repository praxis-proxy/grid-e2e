//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/config"
)

// a and b name the two providers for the stages that move them individually.
var (
	providerA = providers[0]
	providerB = providers[1]
)

// awaitBaseline blocks until the overlay is back to the baseline shape (both candidates,
// mock-a preferred). Every stage starts from here so they run order-independently, and
// registers restoreBaseline in cleanup so it leaves the cluster as it found it.
func awaitBaseline(ctx context.Context, t *testing.T, c klient.Client) routingOverlay {
	t.Helper()
	o, err := waitOverlay(ctx, c, 3*time.Minute, "baseline overlay", func(o routingOverlay) error {
		if len(o.Overlay.Candidates) != 2 {
			return fmt.Errorf("want 2 candidates, have %v", o.clusters())
		}
		if o.top() != "mock-a" {
			return fmt.Errorf("want mock-a preferred, order is %v", o.clusters())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("precondition: overlay not at baseline: %v", err)
	}
	return o
}

// TestPressureReroutesTraffic is the pressure-reroute stage: loading the preferred provider
// (raising mock-a's queue depth) must make the operator re-score, demote it, and publish a
// new overlay revision with mock-b preferred.
func TestPressureReroutesTraffic(t *testing.T) {
	f := features.New("overlay reroutes away from a loaded provider").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("loading mock-a promotes mock-b to rank 0 under a new revision", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			cl := c.Client()
			base := awaitBaseline(ctx, t, cl)
			t.Cleanup(func() { _ = restoreBaseline(context.Background(), cl) })

			if err := setQueueDepth(ctx, cl, providerA, "0.9"); err != nil {
				t.Fatalf("apply pressure to mock-a: %v", err)
			}
			o, err := waitOverlay(ctx, cl, 3*time.Minute, "reroute to mock-b", func(o routingOverlay) error {
				if o.top() != "mock-b" {
					return fmt.Errorf("mock-b not preferred yet, order is %v", o.clusters())
				}
				if o.Revision.Value == base.Revision.Value {
					return fmt.Errorf("revision unchanged (%s) despite reroute", o.Revision.Value[:12])
				}
				return nil
			})
			if err != nil {
				t.Fatalf("overlay did not reroute under pressure: %v", err)
			}
			t.Logf("rerouted: %v → %v (rev %s → %s)", base.clusters(), o.clusters(), base.Revision.Value[:12], o.Revision.Value[:12])
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}

// TestRecoveryRestoresPreferred is the recovery stage: once the load lifts (mock-a's queue
// depth drops back), the operator must re-score and restore mock-a to rank 0.
func TestRecoveryRestoresPreferred(t *testing.T) {
	f := features.New("overlay recovers the preferred provider when load lifts").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("relieving mock-a restores it to rank 0", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			cl := c.Client()
			awaitBaseline(ctx, t, cl)
			t.Cleanup(func() { _ = restoreBaseline(context.Background(), cl) })

			// Drive into the rerouted state first.
			if err := setQueueDepth(ctx, cl, providerA, "0.9"); err != nil {
				t.Fatalf("apply pressure to mock-a: %v", err)
			}
			if _, err := waitOverlay(ctx, cl, 3*time.Minute, "reroute to mock-b", func(o routingOverlay) error {
				if o.top() != "mock-b" {
					return fmt.Errorf("mock-b not preferred yet, order is %v", o.clusters())
				}
				return nil
			}); err != nil {
				t.Fatalf("setup: overlay did not reroute: %v", err)
			}

			// Lift the load: mock-a must reclaim rank 0.
			if err := setQueueDepth(ctx, cl, providerA, "0.1"); err != nil {
				t.Fatalf("relieve mock-a: %v", err)
			}
			o, err := waitOverlay(ctx, cl, 3*time.Minute, "recover mock-a", func(o routingOverlay) error {
				if len(o.Overlay.Candidates) != 2 {
					return fmt.Errorf("want 2 candidates, have %v", o.clusters())
				}
				if o.top() != "mock-a" {
					return fmt.Errorf("mock-a not restored yet, order is %v", o.clusters())
				}
				return nil
			})
			if err != nil {
				t.Fatalf("overlay did not recover: %v", err)
			}
			t.Logf("recovered: candidate order %v (rev %s)", o.clusters(), o.Revision.Value[:12])
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}

// TestFailureClosedRetainsLastKnownGood is the failure-closed stage: when every provider is
// withdrawn (scaled to 0 → health checks fail), the operator must NOT overwrite the overlay
// with an empty candidate set — it retains the last-known-good revision so the data plane
// keeps routing to the last valid target.
func TestFailureClosedRetainsLastKnownGood(t *testing.T) {
	f := features.New("overlay fails closed, retaining last-known-good on full withdrawal").
		WithLabel(config.LabelTestSuite, config.TestSuiteDefault).
		Assess("withdrawing all providers leaves the last overlay intact", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			cl := c.Client()
			awaitBaseline(ctx, t, cl)
			t.Cleanup(func() { _ = restoreBaseline(context.Background(), cl) })

			// The operator shrinks the candidate set as providers go unhealthy; the
			// last-known-good is whatever single candidate was published just before the
			// final one disappears. Withdraw mock-a, settle, capture that as the baseline
			// to retain, then withdraw mock-b and assert the overlay stops changing.
			if err := scaleProvider(ctx, cl, providerA, 0); err != nil {
				t.Fatalf("withdraw mock-a: %v", err)
			}
			lastGood, err := waitOverlay(ctx, cl, 3*time.Minute, "overlay down to mock-b", func(o routingOverlay) error {
				if o.clustersEqual([]string{"mock-b"}) {
					return nil
				}
				return fmt.Errorf("not yet reduced to [mock-b], order is %v", o.clusters())
			})
			if err != nil {
				t.Fatalf("overlay did not reduce to the surviving provider: %v", err)
			}

			// Withdraw the last provider; the operator must refuse to publish an empty
			// overlay and keep lastGood in place.
			if err := scaleProvider(ctx, cl, providerB, 0); err != nil {
				t.Fatalf("withdraw mock-b: %v", err)
			}
			if err := bothProvidersUnavailable(ctx, t, cl); err != nil {
				t.Fatalf("providers did not go Unavailable: %v", err)
			}

			// Give the operator ample time to (not) react, then assert the overlay is
			// byte-for-byte the last-known-good.
			if err := consistentlyOverlay(ctx, cl, 45*time.Second, func(o routingOverlay) error {
				if o.Revision.Value != lastGood.Revision.Value {
					return fmt.Errorf("overlay revision changed to %s (expected retained %s)", o.Revision.Value[:12], lastGood.Revision.Value[:12])
				}
				if len(o.Overlay.Candidates) == 0 {
					return fmt.Errorf("overlay was emptied — operator failed open")
				}
				return nil
			}); err != nil {
				t.Fatalf("failure-closed violated: %v", err)
			}
			t.Logf("failure-closed held: retained rev %s with candidates %v while all providers Unavailable", lastGood.Revision.Value[:12], lastGood.clusters())
			return ctx
		}).
		Feature()
	environment.Test(t, f)
}
