package testenv_test

import (
	"flag"
	"testing"

	_ "github.com/praxis-proxy/grid-e2e/internal/testenv"
)

func TestImportDoesNotRegisterSuiteFlags(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"test-suite", "create-cluster", "workers"} {
		if flag.Lookup(name) != nil {
			t.Errorf("importing shared lifecycle code registered -%s", name)
		}
	}
}
