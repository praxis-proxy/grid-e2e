//go:build e2e

package llmd

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
)

func captureEvidence(ctx context.Context, c *envconf.Config) (map[string]simulatorEvidence, error) {
	client, err := kubernetes.NewForConfig(c.Client().RESTConfig())
	if err != nil {
		return nil, err
	}
	result := make(map[string]simulatorEvidence)
	for _, pool := range llmdPools {
		pod, err := simulatorPod(ctx, c.Client(), pool)
		if err != nil {
			return nil, err
		}
		data, err := client.CoreV1().Pods(llmdNamespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: "main"}).DoRaw(ctx)
		if err != nil {
			return nil, fmt.Errorf("read simulator %s logs: %w", pool, err)
		}
		evidence := simulatorEvidence{UID: pod.UID}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == "main" {
				evidence.Restarts = status.RestartCount
			}
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, "Finished processing request") {
				evidence.Completions = append(evidence.Completions, line)
			}
		}
		for other, previous := range result {
			if previous.UID == evidence.UID {
				return nil, fmt.Errorf("pools %s and %s share simulator Pod UID %s", other, pool, evidence.UID)
			}
		}
		result[pool] = evidence
	}
	return result, nil
}

// qualifiedRequest requires independent completion evidence in exactly one
// simulator, or no completions in either simulator throughout a failure window.
func qualifiedRequest(ctx context.Context, t *testing.T, c *envconf.Config, client *gatewayclient.Client, phase, pool string) llmdReceipt {
	t.Helper()
	before, err := captureEvidence(ctx, c)
	if err != nil {
		t.Fatalf("%s backend evidence before request: %v", phase, err)
	}
	receipt, err := request(ctx, client, phase)
	if err != nil {
		t.Fatalf("%s request: %v", phase, err)
	}
	if pool != "" {
		if err := receipt.Verify(pool); err != nil {
			t.Fatalf("%s response: %v", phase, err)
		}
		err = func() error {
			var lastErr error
			err := wait.For(func(ctx context.Context) (bool, error) {
				lastErr = func(ctx context.Context) error {
					after, err := captureEvidence(ctx, c)
					if err != nil {
						return err
					}
					return verifySimulatorEvidence(before, after, pool, receipt.RequestID)
				}(ctx)
				return lastErr == nil, nil
			}, wait.WithContext(ctx), wait.WithTimeout(20*time.Second), wait.WithInterval(time.Second), wait.WithImmediate())
			if err != nil {
				return fmt.Errorf("%s: %w; last observation: %v", phase+" simulator receipt", err, lastErr)
			}
			return nil
		}()
		if err != nil {
			t.Fatalf("%s independent receipt: %v", phase, err)
		}
		t.Logf("%s independent simulator receipt: pool=%s podUID=%s request-id=%s", phase, pool, before[pool].UID, receipt.RequestID)
	} else {
		deadline := time.NewTimer(6 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			after, err := captureEvidence(ctx, c)
			if err != nil {
				t.Fatalf("%s backend evidence: %v", phase, err)
			}
			if err := verifySimulatorEvidence(before, after, "", ""); err != nil {
				t.Fatalf("%s reached a simulator: %v", phase, err)
			}
			select {
			case <-deadline.C:
				t.Log("failure-closed: zero simulator completions in both pools during observation window")
				return receipt
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-tick.C:
			}
		}
	}
	return receipt
}
