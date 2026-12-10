package grid

import ()

// RankedOverlay contains only the Distributed overlay fields the traffic phases
// assert on.
type RankedOverlay struct {
	Revision struct {
		Value string `json:"value"`
	} `json:"revision"`
	Overlay struct {
		Candidates []struct {
			Cluster string `json:"cluster"`
			Rank    int    `json:"rank"`
		} `json:"candidates"`
	} `json:"overlay"`
}

func TopPool(overlay RankedOverlay) string {
	for _, candidate := range overlay.Overlay.Candidates {
		if candidate.Rank == 0 {
			return candidate.Cluster
		}
	}
	return ""
}
