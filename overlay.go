//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/klient"

	"github.com/praxis-proxy/dockyard/funcs"
)

// routingOverlay is the operator's rendered overlay document (ConfigMap data key
// routing-overlay.json): a content-addressed revision plus the ranked candidate set for the
// consumer gateway. Only the fields the suite asserts on are modelled.
type routingOverlay struct {
	Revision struct {
		Value string `json:"value"`
	} `json:"revision"`
	Scope struct {
		Network string `json:"network"`
		Gateway string `json:"gateway"`
	} `json:"scope"`
	Overlay struct {
		Candidates []overlayCandidate `json:"candidates"`
	} `json:"overlay"`
}

type overlayCandidate struct {
	Name    string `json:"name"`
	Cluster string `json:"cluster"`
	Site    string `json:"site"`
	Rank    int    `json:"rank"`
}

// clusters returns the candidate cluster names in rank order (candidates are already
// score-sorted by the operator; index 0 is the preferred backend).
func (o routingOverlay) clusters() []string {
	out := make([]string, len(o.Overlay.Candidates))
	for i, c := range o.Overlay.Candidates {
		out[i] = c.Cluster
	}
	return out
}

// top returns the rank-0 cluster name, or "" when the overlay has no candidates.
func (o routingOverlay) top() string {
	if len(o.Overlay.Candidates) == 0 {
		return ""
	}
	return o.Overlay.Candidates[0].Cluster
}

// clustersEqual reports whether the candidate clusters match want in rank order.
func (o routingOverlay) clustersEqual(want []string) bool {
	got := o.clusters()
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// readOverlay fetches and parses the consumer overlay ConfigMap. It errors if the ConfigMap
// is missing, unowned, or its routing-overlay.json is absent or malformed.
func readOverlay(ctx context.Context, c klient.Client) (routingOverlay, error) {
	var cm corev1.ConfigMap
	var o routingOverlay
	if err := c.Resources().Get(ctx, consumerOverlayCM, tenantNamespace, &cm); err != nil {
		return o, err
	}
	if cm.Labels["app.kubernetes.io/managed-by"] != "grid-operator" {
		return o, fmt.Errorf("overlay not owned by grid-operator (labels=%v)", cm.Labels)
	}
	raw := cm.Data["routing-overlay.json"]
	if raw == "" {
		return o, fmt.Errorf("routing-overlay.json is empty")
	}
	if err := json.Unmarshal([]byte(raw), &o); err != nil {
		return o, fmt.Errorf("routing-overlay.json is not valid JSON: %w", err)
	}
	if o.Revision.Value == "" {
		return o, fmt.Errorf("overlay has no content-addressed revision")
	}
	return o, nil
}

// waitOverlay polls the overlay until cond is satisfied, returning the matching overlay. It
// is the single convergence primitive the stages assert through.
func waitOverlay(ctx context.Context, c klient.Client, timeout time.Duration, desc string, cond func(routingOverlay) error) (routingOverlay, error) {
	var last routingOverlay
	err := funcs.Retry(ctx, timeout, 3*time.Second, desc, func(ctx context.Context) error {
		o, err := readOverlay(ctx, c)
		if err != nil {
			return err
		}
		last = o
		return cond(o)
	})
	return last, err
}

// consistentlyOverlay asserts cond holds for the overlay continuously over the given window,
// polling every 3s. Unlike waitOverlay (which waits for a change), this proves the overlay
// does NOT change — the shape a failure-closed assertion needs.
func consistentlyOverlay(ctx context.Context, c klient.Client, window time.Duration, cond func(routingOverlay) error) error {
	deadline := time.Now().Add(window)
	for {
		o, err := readOverlay(ctx, c)
		if err != nil {
			return err
		}
		if err := cond(o); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}
