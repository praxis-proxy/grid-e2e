// Package e2e is the end-to-end qualification suite for Grid — the Kubernetes
// control plane for multi-site AI routing (github.com/opendatahub-io, Rust) — plus
// the Praxis ExtProc data plane it feeds. It is a dockyard consumer: dockyard
// (github.com/praxis-proxy/dockyard) owns cluster lifecycle, the generic installers,
// the gateway HTTP SDK, statistics, and the shared wait/retry primitives, while this
// repo supplies the Grid-specific fixtures and the qualification features.
//
// The suite is black-box: it deploys Grid's published image + Helm charts (the
// operator is Rust; its language is irrelevant here) and asserts behaviour through
// the Kubernetes API and gateway traffic. Grid's CRDs (GridNetwork, GridSite,
// InferenceProvider, …) have no Go types, so they are driven via unstructured.
//
// It runs in two lanes off the same code: a kind cluster for fast local iteration
// (-create-cluster=true) and an existing RHOAI/OpenShift cluster for real
// qualification (-create-cluster=false, -kubeconfig). The heavy RHOAI platform
// bootstrap is out of scope here — it is a platform (L2) concern; this suite owns
// Grid-and-below.
package e2e
