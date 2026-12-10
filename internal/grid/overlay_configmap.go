package grid

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// ParseOverlay validates and decodes the operator-owned overlay ConfigMap.
func ParseOverlay(cm *corev1.ConfigMap) (Overlay, error) {
	var o Overlay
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
