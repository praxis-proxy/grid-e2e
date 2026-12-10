package grid

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

func ParseConsumerConfig(cm *corev1.ConfigMap) (PraxisConfig, string, error) {
	var config PraxisConfig
	if cm.Labels["app.kubernetes.io/managed-by"] != "grid-operator" {
		return config, "", fmt.Errorf("consumer config not owned by grid-operator (labels=%v)", cm.Labels)
	}
	raw := cm.Data["praxis.yaml"]
	if raw == "" {
		return config, "", fmt.Errorf("praxis.yaml is empty")
	}
	if err := yaml.Unmarshal([]byte(raw), &config); err != nil {
		return config, raw, fmt.Errorf("praxis.yaml is not valid YAML: %w", err)
	}
	return config, raw, nil
}
