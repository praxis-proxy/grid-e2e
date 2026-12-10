// Package e2e documents the Grid end-to-end qualification suites.
// Tests validate Kubernetes resources, gateway configuration, and HTTP routing
// through the Praxis e2e-framework. Each suite owns its setup and cleanup.
//
// E2E suites require the e2e build tag. They create disposable Kind clusters or
// use an explicitly configured existing cluster. GRID_REPO selects the Grid
// checkout used for charts and local image builds. Unit tests run without a
// cluster or external source checkout.
package e2e
