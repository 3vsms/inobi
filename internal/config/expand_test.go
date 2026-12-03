package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExpandEnv(t *testing.T) {
	t.Run("no variables", func(t *testing.T) {
		t.Parallel()
		got, err := expandEnv("hello world")
		require.NoError(t, err)
		assert.Equal(t, "hello world", got)
	})

	t.Run("expands set variable", func(t *testing.T) {
		t.Setenv("TEST_HOST", "localhost")
		got, err := expandEnv("host: ${TEST_HOST}")
		require.NoError(t, err)
		assert.Equal(t, "host: localhost", got)
	})

	t.Run("expands multiple variables", func(t *testing.T) {
		t.Setenv("TEST_HOST", "localhost")
		t.Setenv("TEST_PORT", "9092")
		got, err := expandEnv("${TEST_HOST}:${TEST_PORT}")
		require.NoError(t, err)
		assert.Equal(t, "localhost:9092", got)
	})

	t.Run("uses default for unset variable", func(t *testing.T) {
		t.Parallel()
		got, err := expandEnv("host: ${UNSET_VAR:-fallback}")
		require.NoError(t, err)
		assert.Equal(t, "host: fallback", got)
	})

	t.Run("set variable overrides default", func(t *testing.T) {
		t.Setenv("TEST_VAR", "real")
		got, err := expandEnv("${TEST_VAR:-fallback}")
		require.NoError(t, err)
		assert.Equal(t, "real", got)
	})

	t.Run("empty default is valid", func(t *testing.T) {
		t.Parallel()
		got, err := expandEnv("val: ${UNSET_VAR:-}")
		require.NoError(t, err)
		assert.Equal(t, "val: ", got)
	})

	t.Run("default with colon", func(t *testing.T) {
		t.Parallel()
		got, err := expandEnv("${UNSET_VAR:-localhost:9092}")
		require.NoError(t, err)
		assert.Equal(t, "localhost:9092", got)
	})

	t.Run("errors on missing variable without default", func(t *testing.T) {
		t.Parallel()
		_, err := expandEnv("${MISSING_VAR}")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "MISSING_VAR")
	})

	t.Run("reports all missing variables", func(t *testing.T) {
		t.Parallel()
		_, err := expandEnv("${MISS_A} and ${MISS_B}")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "MISS_A")
		assert.Contains(t, err.Error(), "MISS_B")
	})

	t.Run("mixed set and missing variables", func(t *testing.T) {
		t.Setenv("TEST_SET", "ok")
		_, err := expandEnv("${TEST_SET} ${MISS_C}")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "MISS_C")
		assert.NotContains(t, err.Error(), "TEST_SET")
	})
}
