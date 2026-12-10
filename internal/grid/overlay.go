package grid

import ()

// Overlay is the operator's rendered overlay document (ConfigMap data key
// routing-overlay.json): a content-addressed revision plus the ranked candidate set for the
// consumer gateway. Only the fields the suite asserts on are modelled.
type Overlay struct {
	Revision struct {
		Value string `json:"value"`
	} `json:"revision"`
	Scope struct {
		Network string `json:"network"`
		Gateway string `json:"gateway"`
	} `json:"scope"`
	Overlay struct {
		Candidates []Candidate `json:"candidates"`
	} `json:"overlay"`
}

type Candidate struct {
	Name    string `json:"name"`
	Cluster string `json:"cluster"`
	Site    string `json:"site"`
	Rank    int    `json:"rank"`
}

// Clusters returns the candidate cluster names in rank order (candidates are already
// score-sorted by the operator; index 0 is the preferred backend).
func (o Overlay) Clusters() []string {
	out := make([]string, len(o.Overlay.Candidates))
	for i, c := range o.Overlay.Candidates {
		out[i] = c.Cluster
	}
	return out
}

// Top returns the rank-0 cluster name, or "" when the overlay has no candidates.
func (o Overlay) Top() string {
	if len(o.Overlay.Candidates) == 0 {
		return ""
	}
	return o.Overlay.Candidates[0].Cluster
}

// ClustersEqual reports whether the candidate clusters match want in rank order.
func (o Overlay) ClustersEqual(want []string) bool {
	got := o.Clusters()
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
