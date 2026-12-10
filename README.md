# grid-e2e

End-to-end tests for Grid routing, generated gateway configuration, and the
Praxis gateway and ExtProc data plane. Tests exercise Kubernetes resources and
HTTP traffic using the [Praxis e2e-framework](https://github.com/praxis-proxy/e2e-framework).

## Requirements

- Go 1.26 or newer, as specified in [go.mod](./go.mod).
- A Grid source checkout containing its Helm charts, configured with `GRID_REPO`.
- For disposable clusters: Docker with a running daemon and `kind` on `PATH`.
- For existing clusters: a kubeconfig with permission to manage CRDs,
  cluster-scoped Grid resources, RBAC, and test workloads.
- Network access to download Go modules, charts, CRDs, and container images.

Helm operations use the framework's Go SDK; a Helm CLI is not required.
Unit tests and compilation checks require only Go. Generated API types are
checked in, so code generation is not part of normal setup.

## Quick start

From the repository root, set the **absolute** path to a Grid checkout:

```sh
export GRID_REPO="/absolute/path/to/grid"
```

The suites use `charts/grid-operator`, `charts/grid-mock-providers`, and
`charts/praxis-gateway` from that checkout. Each suite validates the charts it
needs before provisioning a cluster. Use a Grid revision compatible with the
[pinned API schemas](./internal/apis/grid/v1alpha1/README.md).

Run the unit tests:

```sh
go test -race ./...
```

Run one E2E suite on a disposable Kind cluster:

```sh
go test -tags=e2e ./suites/gateway -timeout=30m -count=1 -v
```

Each suite creates its own cluster, builds the Grid operator and mock-provider
images from `GRID_REPO`, installs dependencies, and runs its tests. The cluster
is deleted after the run, including failed runs. Add `-keep-cluster` to retain
it for inspection.

Select a single test with Go's usual `-run` flag:

```sh
go test -tags=e2e ./suites/readonly \
  -run '^TestGridRendersConsumerPraxisConfig$' -timeout=30m -count=1 -v
```

## Suites

| Package | Coverage |
| --- | --- |
| [readonly](./suites/readonly) | Provider readiness, overlay ranking, generated gateway configuration, routing, and distribution revisions |
| [pressure](./suites/pressure) | Ranking under load, recovery, and retention of the last known good overlay |
| [gateway](./suites/gateway) | Backend attribution during rerouting, gateway withdrawal, and restoration |
| [lifecycle](./suites/lifecycle) | Ordered deletion and isolation between independent deployments |
| [llmd](./suites/llmd) | Routing through llm-d pools, pressure and recovery, and ExtProc failure-closed behavior |

The read-only suite shares its resources across parallel checks. Mutating tests
create their own resources; the lifecycle tests also run in parallel. Each suite
has a separate test binary and cluster in managed mode.

### llm-d

The llm-d suite additionally requires a Praxis ExtProc image built with the
`k8s-e2e` Cargo feature, which provides the request-body oracle used by the tests.
Set `EXTPROC_IMAGE` to that image. For Kind, the image must already exist in the
local Docker image store; the suite loads it into its cluster. For an existing
cluster, the image must be available to its nodes.

```sh
export EXTPROC_IMAGE="praxis-extproc:e2e"
go test -tags=e2e ./suites/llmd -timeout=60m -count=1 -v
```

This suite installs Istio and the InferencePool API, then creates two simulator
and endpoint-picker pools, Grid routing resources, a gateway, and ExtProc.
Successful requests must identify the selected pool and match independent
simulator logs and the ExtProc request-body digest. Failure checks withdraw
ExtProc while keeping ingress available and require no backend completions.

The pinned simulator and endpoint-picker images target Linux/amd64. This is a
routing qualification, not coverage of KServe, MaaS, authentication, TLS/mTLS, or
AI Gateway Controller reconciliation. OpenShift compatibility has not been
validated.

With the ExtProc image prepared, run every suite:

```sh
go test -tags=e2e -p=1 ./suites/... -timeout=60m -count=1 -v
```

Increase `-p` to run multiple suite binaries and clusters concurrently when the
host has sufficient resources. `-parallel` controls tests that call
`t.Parallel()` within a suite.

## Existing test cluster

Pass a kubeconfig explicitly to reuse a cluster:

```sh
export KUBECONFIG="/absolute/path/to/test-kubeconfig"
go test -tags=e2e ./suites/gateway \
  -kubeconfig="$KUBECONFIG" -timeout=30m -count=1 -v
```

Use a dedicated test cluster: suites install shared dependencies, change routing,
and delete test resources. Run one suite at a time on a shared cluster. The
existing-cluster path does not build or load host images; deployments use chart
image defaults, with the ExtProc override described above.

`-install-deps=false` requires an existing cluster with a compatible Grid
operator, CRDs, RBAC, and workload images. Mock-provider suites still create and
remove their test resources. The llm-d suite instead attaches to preinstalled
qualification workloads: successful teardown still deletes its Grid resources,
but leaves the workload namespace in place.

Successful mutating tests remove their private resources in order and honor
finalizers. Failed mutating tests preserve them for inspection until
managed-cluster deletion. The read-only suite always cleans up its shared
resources. Existing clusters and their shared dependency installations are retained.

## Configuration

| Variable | Purpose | Default |
| --- | --- | --- |
| `GRID_REPO` | Absolute path to the Grid source checkout and charts | Required for provisioning; not needed when attaching to existing llm-d workloads |
| `GRID_OPERATOR_CHART` | Operator chart directory, packaged chart, or OCI reference | `$GRID_REPO/charts/grid-operator` |
| `GRID_OPERATOR_CHART_VERSION` | Version of a remote operator chart | Selected chart's default |
| `GRID_IMAGE_TAG` | Tag for operator and mock-provider images built for Kind | Unique tag per suite process |
| `EXTPROC_IMAGE` | ExtProc image for the llm-d suite | `praxis-extproc:dev` |

Use absolute paths for local chart overrides. Selecting an operator chart does
not replace the other charts or source builds from `GRID_REPO`. Kind always uses
its locally built operator image; existing clusters use the operator chart's
image defaults.

| Flag | Purpose | Default |
| --- | --- | --- |
| `-kubeconfig` | Use an existing cluster | Create a disposable Kind cluster when no kubeconfig is configured |
| `-install-deps` | Install the operator and shared dependencies | `true` |
| `-keep-cluster` | Retain a managed Kind cluster after the run | `false` |
| `-gateway-api-version` | Gateway API CRD release | `v1.5.1` |

Pass suite flags to a package under `suites`, not to `./...`.

## Development and CI

Run the checks without provisioning Kubernetes:

```sh
go test -race ./...
go test -tags=e2e ./suites/... -list .
go vet -tags=e2e ./...
```

The [CI workflow](./.github/workflows/ci.yml) runs these checks and verifies Go
formatting. Test discovery with `-list .` compiles the E2E suites and skips cluster
setup. Passing these checks does not establish that the suites pass on a live
cluster; run the affected suites before releasing changes to their behavior.

The [VS Code tasks](./.vscode/tasks.json) and
[debug configurations](./.vscode/launch.json) read `GRID_REPO` and `EXTPROC_IMAGE`
from the editor's environment and prompt for a kubeconfig where needed. Set the
environment before starting the editor.

Test resource definitions, actions, and assertions belong beside each scenario.
Shared infrastructure setup belongs in the suite. Use the framework's Kubernetes
clients, Helm support, port forwarding, and waits directly; keep custom helpers
focused on Grid behavior and HTTP evidence.

- [internal/apis/grid/v1alpha1](./internal/apis/grid/v1alpha1): generated Grid API types and regeneration instructions.
- [internal/testenv](./internal/testenv): source builds and shared operator setup.
- [internal/grid](./internal/grid): Grid data models, provider controls, and ordered cleanup.
- [internal/gatewayclient](./internal/gatewayclient): HTTP request mechanics.
- [internal/traffic](./internal/traffic): backend attribution and simulator evidence validation.
