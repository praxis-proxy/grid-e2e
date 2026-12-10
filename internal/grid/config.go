package grid

import (
	"fmt"
)

type PraxisConfig struct {
	Listeners []struct {
		Address      string   `json:"address"`
		FilterChains []string `json:"filter_chains"`
	} `json:"listeners"`
	FilterChains []FilterChain `json:"filter_chains"`
}

type FilterChain struct {
	Name    string   `json:"name"`
	Filters []Filter `json:"filters"`
}

type Filter struct {
	Filter      string         `json:"filter"`
	Candidates  []CandidateRef `json:"candidates"`
	Credentials []Credential   `json:"credentials"`
	Clusters    []Cluster      `json:"clusters"`
}

type CandidateRef struct {
	Cluster string `json:"cluster"`
}

type Credential struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Key       string `json:"key"`
	Strategy  string `json:"strategy"`
	File      string `json:"file"`
}

type Cluster struct {
	Name      string   `json:"name"`
	Endpoints []string `json:"endpoints"`
}

func (config PraxisConfig) FilterByName(name string) (Filter, error) {
	for _, chain := range config.FilterChains {
		for _, filter := range chain.Filters {
			if filter.Filter == name {
				return filter, nil
			}
		}
	}
	return Filter{}, fmt.Errorf("filter %q is absent", name)
}

func (config PraxisConfig) CandidateClusters() []string {
	route, _ := config.FilterByName("intelligent_route")
	out := make([]string, len(route.Candidates))
	for i, candidate := range route.Candidates {
		out[i] = candidate.Cluster
	}
	return out
}
