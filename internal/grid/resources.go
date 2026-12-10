//go:build e2e

package grid

import (
	gridv1alpha1 "github.com/praxis-proxy/grid-e2e/internal/apis/grid/v1alpha1"
)

// Dynamic status inspection uses the generated API's group and version.
var ProviderGVK = gridv1alpha1.GroupVersion.WithKind("InferenceProvider")
