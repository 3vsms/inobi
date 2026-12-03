package engine

import (
	"testing"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/vm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunExprReusesVMs(t *testing.T) {
	t.Parallel()
	prog, err := expr.Compile(`event.n * 2`, expr.Env(matchEnv{}))
	require.NoError(t, err)

	for i := range 100 {
		out, err := runExpr(prog, matchEnv{Event: map[string]any{"n": i}})
		require.NoError(t, err)
		assert.Equal(t, i*2, out)
	}

	_, err = runExpr(nil, matchEnv{})
	require.ErrorIs(t, err, errNilProgram)
}

func TestRunExprPointerEnv(t *testing.T) {
	t.Parallel()
	prog, err := expr.Compile(`project(event.a, "p") == 1`, expr.Env(extMatchEnv{}))
	require.NoError(t, err)

	projected := map[string]any{}
	env := &extMatchEnv{
		Event:   map[string]any{"a": 1},
		Project: func(v any, f string) any { projected[f] = v; return v },
	}
	out, err := runExpr(prog, env)
	require.NoError(t, err)
	assert.Equal(t, true, out)
	assert.Equal(t, 1, projected["p"])
}

func TestRunExprClearsPooledVM(t *testing.T) {
	t.Parallel()
	prog, err := expr.Compile(`let x = event.n; x + 1`, expr.Env(matchEnv{}))
	require.NoError(t, err)
	event := map[string]any{"n": 1}

	v := new(vm.VM)
	out, err := runOn(v, prog, matchEnv{Event: event})
	require.NoError(t, err)
	assert.Equal(t, 2, out)

	assert.Empty(t, v.Stack)
	assert.Empty(t, v.Scopes)
	for i, val := range v.Variables {
		assert.Nil(t, val, "variable %d still referenced", i)
	}
	// Still usable afterwards.
	out, err = runOn(v, prog, matchEnv{Event: map[string]any{"n": 5}})
	require.NoError(t, err)
	assert.Equal(t, 6, out)
}
