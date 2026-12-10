# Grid API types

This package contains generated Go types for `GridNetwork`, `GridSite`, and
`InferenceProvider`, their list types, and deepcopy methods. Tests register
`AddToScheme` on the framework client's scheme before creating typed objects.
There is no generated clientset: tests use the framework's Kubernetes client.

## Source and regeneration

[crds.yaml](./crds.yaml) is a snapshot of Grid's `deploy/crds/gridnetwork.yaml`,
`deploy/crds/gridsite.yaml`, and `deploy/crds/inferenceprovider.yaml`, in that order,
from Grid commit `9cf1a900c6827e6c2f0c805728e5086f9baf73c9`.
It is a generation input, not a second CRD installation path. Suite setup still
installs CRDs through the Grid operator chart.

Run from the repository root:

```sh
go generate ./internal/apis/grid/v1alpha1
go test ./internal/apis/grid/v1alpha1
```

[generate.go](./generate.go) pins
[crd2go](https://github.com/crd2go/crd2go) for schema-to-Go generation and
[controller-gen](https://github.com/kubernetes-sigs/controller-tools) for deepcopy
methods. Go automatically selects the newer toolchain required by the generator;
this does not change the test module's minimum Go version. Generated files are
checked in, so ordinary builds and tests do not run the generators.

To update the API, replace the schema snapshot from a known Grid revision, update
the revision above, regenerate, and review both the generated diff and test
setups. Do not edit the generated files by hand.
