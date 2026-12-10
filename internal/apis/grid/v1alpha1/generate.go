package v1alpha1

// Generate from the pinned upstream CRD schemas; no Kubernetes clientset is needed.
//go:generate go run github.com/crd2go/crd2go/cmd/crd2go@v0.0.0-20261202165009-dffee0243973 -config crd2go.yaml -input crds.yaml -output . -gv grid.praxis-proxy.io/v1alpha1
//go:generate go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 object paths=.
