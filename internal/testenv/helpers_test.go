package testenv_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/praxis-proxy/grid-e2e/internal/testenv"
)

func TestValidateGridRepo(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "Grid checkout")
	chartDir := filepath.Join(repo, "charts", "praxis-gateway")
	if err := os.MkdirAll(chartDir, 0o755); err != nil {
		t.Fatal(err)
	}
	chartFile := filepath.Join(chartDir, "Chart.yaml")
	if err := os.WriteFile(chartFile, []byte("apiVersion: v2\nname: praxis-gateway\nversion: 0.1.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "charts", "invalid", "Chart.yaml"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		repo   string
		charts []string
		want   string
	}{
		{name: "unset", want: "GRID_REPO is required"},
		{name: "relative", repo: "../grid", want: "absolute path"},
		{name: "missing checkout", repo: filepath.Join(repo, "missing"), want: "GRID_REPO:"},
		{name: "file instead of checkout", repo: chartFile, want: "must be a directory"},
		{name: "valid chart with spaces in path", repo: repo, charts: []string{"praxis-gateway"}},
		{name: "missing chart", repo: repo, charts: []string{"grid-operator"}, want: "required Grid chart \"grid-operator\""},
		{name: "chart metadata is a directory", repo: repo, charts: []string{"invalid"}, want: "must be a file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GRID_REPO", tc.repo)
			err := testenv.ValidateGridRepo(tc.charts...)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				if got := testenv.Chart("praxis-gateway"); got != chartDir {
					t.Fatalf("chart path = %q, want %q", got, chartDir)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}
