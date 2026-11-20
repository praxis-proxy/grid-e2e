# grid-e2e

End-to-end qualification for [Grid](https://github.com/opendatahub-io) — the
Kubernetes control plane for multi-site AI routing — and the Praxis ExtProc data
plane it feeds. Built on [dockyard](https://github.com/praxis-proxy/dockyard).

Grid is a Rust operator; this suite is **black-box** — it deploys Grid's published
image and Helm charts and asserts behaviour through the Kubernetes API and gateway
traffic, so the operator's language is irrelevant. Grid's CRDs (`GridNetwork`,
`GridSite`, `InferenceProvider`, …) are driven via unstructured clients.

## Layers

- **dockyard (L1)** — cluster lifecycle, generic installers + `Deps` builder, the
  gateway HTTP SDK, `stats`, port-forward, and the shared `Retry`/`Poll` helpers.
- **grid-e2e (this repo, L3)** — the Grid fixtures (operator, sites, mock providers,
  serving pools) and the qualification features.

## Two lanes, one codebase

| Lane | Flags | Use |
|------|-------|-----|
| **kind** | `-create-cluster=true` | fast local iteration against a disposable cluster |
| **existing (RHOAI/OpenShift)** | `-create-cluster=false -kubeconfig=…` | real qualification against a provisioned platform |

The heavy RHOAI platform bootstrap (GitOps/Argo/operators) is **out of scope** — it is
a platform (L2) concern. This suite owns Grid and below.

## Run

```sh
# kind lane (dev)
go test -tags e2e ./... -create-cluster=true -v

# existing cluster (qualification)
go test -tags e2e ./... -create-cluster=false -v
```

## Status

Scaffold. The suite wires a dockyard `Environment` and a placeholder convergence
feature; the Grid install deps and the baseline / pressure-reroute / recovery /
failure-closed qualification stages are the next work.
