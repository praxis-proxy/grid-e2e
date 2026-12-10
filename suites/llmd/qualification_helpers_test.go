//go:build e2e

package llmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/praxis-proxy/e2e-framework/klient"
	"github.com/praxis-proxy/e2e-framework/klient/k8s/resources"
	"github.com/praxis-proxy/e2e-framework/klient/portforward"
	"github.com/praxis-proxy/e2e-framework/klient/wait"
	"github.com/praxis-proxy/e2e-framework/pkg/envconf"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/praxis-proxy/grid-e2e/internal/gatewayclient"
	"github.com/praxis-proxy/grid-e2e/internal/grid"
)

const (
	llmdSimulatorPort    = 8000
	llmdExtProcMarker    = "X-Praxis-ExtProc-Response"
	llmdBodyDigestHeader = "X-Qualification-Request-Sha256"
)

// request sends one chat completion through the Istio Grid gateway. The
// request ID proves the simulator received it, the body oracle identifies the
// pool, and the ExtProc digest proves the filter processed the exact request.
func request(ctx context.Context, client *gatewayclient.Client, marker string) (llmdReceipt, error) {
	marker = fmt.Sprintf("grid-e2e-%s-%d", marker, time.Now().UnixNano())
	payload := map[string]any{
		"model": llmdModelName,
		"messages": []map[string]string{
			{"role": "user", "content": fmt.Sprintf("llmd receipt %s", marker)},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return llmdReceipt{}, err
	}
	digest := sha256.Sum256(body)

	resp, err := client.Post(
		ctx,
		"/v1/chat/completions",
		json.RawMessage(body),
		gatewayclient.Header("X-Request-ID", marker),
	)
	if err != nil {
		return llmdReceipt{}, err
	}

	receipt := llmdReceipt{
		RequestID:     resp.Header.Get("X-Request-ID"),
		ExtProcMarker: resp.Header.Get(llmdExtProcMarker),
		BodyDigest:    resp.Header.Get(llmdBodyDigestHeader),
		ExpectedHash:  hex.EncodeToString(digest[:]),
		StatusCode:    resp.StatusCode,
		Body:          resp.String(),
	}
	for _, pool := range llmdPools {
		if strings.Contains(receipt.Body, llmdPoolOracles[pool]) {
			receipt.Pool = pool
			break
		}
	}
	return receipt, nil
}

func simulatorPod(ctx context.Context, c klient.Client, pool string) (*corev1.Pod, error) {
	var pods corev1.PodList
	selector := labels.SelectorFromSet(labels.Set{
		"app.kubernetes.io/name":     "llm-d-sim",
		"praxis.fast/simulator-pool": pool,
	})
	if err := c.Resources().WithNamespace(llmdNamespace).List(ctx, &pods, resources.WithLabelSelector(selector.String())); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		if pods.Items[i].Status.Phase != corev1.PodRunning {
			continue
		}
		for _, condition := range pods.Items[i].Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				return &pods.Items[i], nil
			}
		}
	}
	return nil, fmt.Errorf("no Ready simulator Pod for pool %s", pool)
}

func simulatorAdmin(ctx context.Context, c *envconf.Config, pool, method string, body []byte) (map[string]any, error) {
	forward, err := portforward.Service(ctx, c.Client().RESTConfig(), llmdNamespace, pool+"-simulator", llmdSimulatorPort)
	if err != nil {
		return nil, err
	}
	defer forward.Close()
	req, err := http.NewRequestWithContext(ctx, method, ("http://"+forward.Addr())+"/admin/config", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("simulator %s /admin/config: %w", pool, err)
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("simulator %s /admin/config returned %d: %s", pool, resp.StatusCode, data)
	}
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("decode simulator config: %w", err)
	}
	return result, nil
}

func setPressure(ctx context.Context, c *envconf.Config, pool string, value float64) error {
	config, err := simulatorAdmin(ctx, c, pool, http.MethodGet, nil)
	if err != nil {
		return fmt.Errorf("read simulator config for %s: %w", pool, err)
	}
	fakeMetrics, ok := config["fake-metrics"].(map[string]any)
	if !ok {
		return fmt.Errorf("simulator %s config has no fake-metrics", pool)
	}
	fakeMetrics["waiting-requests"] = value
	updated, err := json.Marshal(map[string]any{"fake-metrics": fakeMetrics})
	if err != nil {
		return err
	}
	if _, err := simulatorAdmin(ctx, c, pool, http.MethodPost, updated); err != nil {
		return err
	}
	if err := waitQueue(ctx, c, pool, value); err != nil {
		return err
	}
	return touchProvider(ctx, c.Client(), pool)
}

func restoreMetrics(ctx context.Context, c *envconf.Config, pool string, original map[string]any) error {
	updated, err := json.Marshal(map[string]any{"fake-metrics": original})
	if err != nil {
		return err
	}
	if _, err := simulatorAdmin(ctx, c, pool, http.MethodPost, updated); err != nil {
		return err
	}
	queue, ok := original["waiting-requests"].(float64)
	if !ok {
		return fmt.Errorf("simulator %s original waiting-requests is not numeric", pool)
	}
	if err := waitQueue(ctx, c, pool, queue); err != nil {
		return err
	}
	return touchProvider(ctx, c.Client(), pool)
}

// Wait for EPP to sample the simulator before waking Grid. Otherwise the
// provider watch can reconcile against the previous EPP sample.
func waitQueue(ctx context.Context, c *envconf.Config, pool string, want float64) error {
	forward, err := portforward.Service(ctx, c.Client().RESTConfig(), llmdNamespace, pool+"-epp-metrics", 9090)
	if err != nil {
		return err
	}
	defer forward.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	return func() error {
		var lastErr error
		err := wait.For(func(ctx context.Context) (bool, error) {
			lastErr = func(ctx context.Context) error {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+forward.Addr()+"/metrics", nil)
				if err != nil {
					return err
				}
				response, err := client.Do(req)
				if err != nil {
					return err
				}
				defer func() { _ = response.Body.Close() }()
				if response.StatusCode != http.StatusOK {
					return fmt.Errorf("EPP metrics returned %d", response.StatusCode)
				}
				data, err := io.ReadAll(response.Body)
				if err != nil {
					return err
				}
				for _, line := range strings.Split(string(data), "\n") {
					fields := strings.Fields(line)
					if len(fields) < 2 || (fields[0] != llmdQueueMetric && !strings.HasPrefix(fields[0], llmdQueueMetric+"{")) {
						continue
					}
					value, err := strconv.ParseFloat(fields[1], 64)
					if err != nil {
						return err
					}
					if value != want {
						return fmt.Errorf("EPP queue sample=%g, want %g", value, want)
					}
					return nil
				}
				return fmt.Errorf("EPP does not export %s yet", llmdQueueMetric)
			}(ctx)
			return lastErr == nil, nil
		}, wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(2*time.Second), wait.WithImmediate())
		if err != nil {
			return fmt.Errorf("%s: %w; last observation: %v", pool+" EPP queue sample", err, lastErr)
		}
		return nil
	}()
}

// touchProvider forces a Grid reconcile after a live simulator metric
// change. The current operator does not watch simulator Pods or EPP Services.
func touchProvider(ctx context.Context, c klient.Client, pool string) error {
	provider := &unstructured.Unstructured{}
	provider.SetGroupVersionKind(grid.ProviderGVK)
	if err := c.Resources().Get(ctx, pool, "", provider); err != nil {
		return fmt.Errorf("get InferenceProvider %s: %w", pool, err)
	}
	annotations := provider.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations["grid-e2e.praxis-proxy.io/last-lever-change"] = time.Now().UTC().Format(time.RFC3339Nano)
	provider.SetAnnotations(annotations)
	if err := c.Resources().Update(ctx, provider); err != nil {
		return fmt.Errorf("touch InferenceProvider %s: %w", pool, err)
	}
	return nil
}
