package testenv

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// ValidateGridRepo checks local chart inputs before a suite provisions its cluster.
// An absolute path is required because Go runs each suite from its own directory.
func ValidateGridRepo(charts ...string) error {
	repo := os.Getenv("GRID_REPO")
	if repo == "" {
		return fmt.Errorf("GRID_REPO is required: set it to the absolute path of a Grid checkout")
	}
	if !filepath.IsAbs(repo) {
		return fmt.Errorf("GRID_REPO must be an absolute path, got %q", repo)
	}
	info, err := os.Stat(repo)
	if err != nil {
		return fmt.Errorf("GRID_REPO: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("GRID_REPO must be a directory, got %q", repo)
	}
	for _, name := range charts {
		path := filepath.Join(Chart(name), "Chart.yaml")
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("required Grid chart %q: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("required Grid chart %q: %s must be a file", name, path)
		}
	}
	return nil
}

func Chart(name string) string { return filepath.Join(os.Getenv("GRID_REPO"), "charts", name) }

// ImageTag is unique per run unless overridden. Mutable local tags can leave an old
// ready pod in place after a rebuilt image is loaded into kind, hiding a broken new pod.
func ImageTag() string {
	if tag := os.Getenv("GRID_IMAGE_TAG"); tag != "" {
		return tag
	}
	return fmt.Sprintf("e2e-%d", time.Now().UnixNano())
}
