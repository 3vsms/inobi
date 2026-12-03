package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolvePath(t *testing.T) {
	t.Parallel()

	abs, err := filepath.Abs("x")
	require.NoError(t, err)
	base := filepath.Join("cfg", "dir")

	tests := []struct {
		name string
		path string
		want string
	}{
		{"empty", "", ""},
		{"relative", "rules/", filepath.Join(base, "rules")},
		{"parent", "../rules", filepath.Join("cfg", "rules")},
		{"absolute", abs, abs},
		{"abstract socket", "@inobi", "@inobi"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, resolvePath(tt.path, base))
		})
	}
}

func TestLoadConfigResolvesPaths(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.Mkdir(dir, 0o750))
	alerts := filepath.Join(t.TempDir(), "alerts.json")
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, fmt.Appendf(nil, `
input:
  type: file
  path: events.json
rules:
  directory: ../rules/
outputs:
  - type: file
    path: %s
`, alerts), 0o600))

	cfg, err := LoadConfig(path)
	require.NoError(t, err)

	parent := filepath.Dir(dir)
	assert.Equal(t, filepath.Join(dir, "events.json"), cfg.Input.File.Path)
	assert.Equal(t, filepath.Join(parent, "rules"), cfg.Rules.Directory)
	assert.Equal(t, filepath.Join(dir, "state"), cfg.State.Directory, "default state dir")
	assert.Empty(t, cfg.Scopes.Directory, "unset stays unset")
	assert.Equal(t, alerts, cfg.Outputs[0].File.Path)
}
