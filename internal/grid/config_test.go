package grid

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestGridWireModels(t *testing.T) {
	t.Parallel()
	var overlay Overlay
	if overlay.Top() != "" || !overlay.ClustersEqual(nil) {
		t.Fatal("an empty overlay must have no preferred candidate")
	}
	const document = `{"revision":{"value":"r1"},"overlay":{"candidates":[{"cluster":"first","rank":1},{"cluster":"rank-zero","rank":0}]}}`
	if err := json.Unmarshal([]byte(document), &overlay); err != nil {
		t.Fatal(err)
	}
	if overlay.Top() != "first" || !overlay.ClustersEqual([]string{"first", "rank-zero"}) {
		t.Fatalf("base overlay must preserve document order: %+v", overlay)
	}
	var ranked RankedOverlay
	if err := json.Unmarshal([]byte(document), &ranked); err != nil {
		t.Fatal(err)
	}
	if TopPool(ranked) != "rank-zero" {
		t.Fatal("llmd must select the explicit rank-zero candidate")
	}
	var config PraxisConfig
	if err := yaml.Unmarshal([]byte(`listeners:
  - address: "0.0.0.0:8080"
    filter_chains: [main]
filter_chains:
  - name: main
    filters:
      - filter: intelligent_route
        candidates:
          - cluster: mock-a
          - cluster: mock-b
`), &config); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(config.CandidateClusters(), []string{"mock-a", "mock-b"}) {
		t.Fatalf("candidate order: %v", config.CandidateClusters())
	}
	if _, err := config.FilterByName("missing"); err == nil || !strings.Contains(err.Error(), `filter "missing" is absent`) {
		t.Fatalf("missing filter error: %v", err)
	}
}
