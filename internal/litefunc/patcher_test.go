package litefunc

import (
	"testing"

	"github.com/expr-lang/expr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type matchEnv struct {
	Event map[string]any `expr:"event"`
}

type aggEnv struct {
	Events []map[string]any `expr:"events"`
}

func loadTestRegistry(t *testing.T, yaml string) *Registry {
	t.Helper()
	reg, err := LoadBytes([]byte(yaml))
	require.NoError(t, err)
	return reg
}

func TestPatcher_SingleArg(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isServiceAccount:
    args: [username]
    environments: [match]
    expr: 'username startsWith "svc-" or username endsWith "$" or username startsWith "app-"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isServiceAccount(event.user.name)`, opts...)
	require.NoError(t, err)

	tests := []struct {
		name  string
		event map[string]any
		want  bool
	}{
		{"svc prefix", map[string]any{"user": map[string]any{"name": "svc-myapp"}}, true},
		{"app prefix", map[string]any{"user": map[string]any{"name": "app-worker"}}, true},
		{"dollar suffix", map[string]any{"user": map[string]any{"name": "SYSTEM$"}}, true},
		{"no match", map[string]any{"user": map[string]any{"name": "john"}}, false},
		{"nil value", map[string]any{"user": map[string]any{"name": nil}}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := expr.Run(program, matchEnv{Event: tt.event})
			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}

	t.Run("missing parent field", func(t *testing.T) {
		t.Parallel()
		_, err := expr.Run(program, matchEnv{Event: map[string]any{}})
		require.Error(t, err)
	})
}

func TestPatcher_MultiArg(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
inRange:
    args: [val, low, high]
    environments: [match]
    expr: 'val >= low and val <= high'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`inRange(event.score, 10, 100)`, opts...)
	require.NoError(t, err)

	tests := []struct {
		name  string
		score any
		want  bool
	}{
		{"in range", 50, true},
		{"at low boundary", 10, true},
		{"at high boundary", 100, true},
		{"below range", 5, false},
		{"above range", 150, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := expr.Run(program, matchEnv{Event: map[string]any{"score": tt.score}})
			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestPatcher_ArgUsedMultipleTimes(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isSelfTransfer:
    args: [src, dst]
    environments: [match]
    expr: 'src == dst and src != ""'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isSelfTransfer(event.src, event.dst)`, opts...)
	require.NoError(t, err)

	result, err := expr.Run(program, matchEnv{Event: map[string]any{"src": "user1", "dst": "user1"}})
	require.NoError(t, err)
	assert.True(t, result.(bool))
	result, err = expr.Run(program, matchEnv{Event: map[string]any{"src": "user1", "dst": "user2"}})
	require.NoError(t, err)
	assert.False(t, result.(bool))
	result, err = expr.Run(program, matchEnv{Event: map[string]any{"src": "", "dst": ""}})
	require.NoError(t, err)
	assert.False(t, result.(bool))
}

func TestPatcher_NoMatchPassesThrough(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isServiceAccount:
    args: [username]
    environments: [match]
    expr: 'username startsWith "svc-"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`event.field == "hello"`, opts...)
	require.NoError(t, err)

	result, err := expr.Run(program, matchEnv{Event: map[string]any{"field": "hello"}})
	require.NoError(t, err)
	assert.True(t, result.(bool))
}

func TestPatcher_MultipleCalls(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isService(event.src) or isService(event.dst)`, opts...)
	require.NoError(t, err)

	tests := []struct {
		name  string
		event map[string]any
		want  bool
	}{
		{"src is service", map[string]any{"src": "svc-app", "dst": "john"}, true},
		{"dst is service", map[string]any{"src": "john", "dst": "svc-app"}, true},
		{"both service", map[string]any{"src": "svc-a", "dst": "svc-b"}, true},
		{"neither", map[string]any{"src": "john", "dst": "jane"}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := expr.Run(program, matchEnv{Event: tt.event})
			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestPatcher_NestedMemberAccess(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isAdmin:
    args: [role]
    environments: [match]
    expr: 'role == "admin" or role == "superadmin"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isAdmin(event["user"]["role"])`, opts...)
	require.NoError(t, err)

	result, err := expr.Run(program, matchEnv{Event: map[string]any{
		"user": map[string]any{"role": "admin"},
	}})
	require.NoError(t, err)
	assert.True(t, result.(bool))
	result, err = expr.Run(program, matchEnv{Event: map[string]any{
		"user": map[string]any{"role": "viewer"},
	}})
	require.NoError(t, err)
	assert.False(t, result.(bool))
}

func TestPatcher_ArityMismatch(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	_, err := expr.Compile(`isService(event.a, event.b)`, opts...)
	assert.Error(t, err)
}

func TestPatcher_EnvironmentFiltering(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
matchOnly:
    args: [x]
    environments: [match]
    expr: 'x == "test"'
extOnly:
    args: [x]
    environments: [extended_match]
    expr: 'x == "test"'
both:
    args: [x]
    environments: [match, extended_match]
    expr: 'x == "test"'
`)

	matchPatcher := reg.NewPatcher(EnvMatch)
	extPatcher := reg.NewPatcher(EnvExtendedMatch)
	aggPatcher := reg.NewPatcher(EnvAggregation)

	assert.Contains(t, matchPatcher.funcs, "matchOnly")
	assert.Contains(t, matchPatcher.funcs, "both")
	assert.NotContains(t, matchPatcher.funcs, "extOnly")

	assert.Contains(t, extPatcher.funcs, "extOnly")
	assert.Contains(t, extPatcher.funcs, "both")
	assert.NotContains(t, extPatcher.funcs, "matchOnly")

	assert.Nil(t, aggPatcher)
}

func TestPatcher_TypeMismatchReturnsError(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isService(event.user.name)`, opts...)
	require.NoError(t, err)

	_, err = expr.Run(program, matchEnv{Event: map[string]any{"user": map[string]any{"name": 42}}})
	require.Error(t, err)

	_, err = expr.Run(program, matchEnv{Event: map[string]any{"user": map[string]any{"name": []int{1, 2}}}})
	require.Error(t, err)
}

func TestPatcher_NilRegistryReturnsNilOpts(t *testing.T) {
	t.Parallel()
	var reg *Registry
	opts, _ := reg.CompileOpts(EnvMatch)
	assert.Nil(t, opts)
}

func TestPatcher_BodyVariants(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		yaml       string
		expr       string
		trueEvent  map[string]any
		falseEvent map[string]any
	}{
		{
			name: "conditional",
			yaml: `
classify:
    args: [score]
    environments: [match]
    expr: 'score > 90 ? true : false'
`,
			expr:       `classify(event.score)`,
			trueEvent:  map[string]any{"score": 95},
			falseEvent: map[string]any{"score": 50},
		},
		{
			name: "builtin function",
			yaml: `
hasMany:
    args: [arr]
    environments: [match]
    expr: 'len(arr) > 3'
`,
			expr:       `hasMany(event.items)`,
			trueEvent:  map[string]any{"items": []any{1, 2, 3, 4}},
			falseEvent: map[string]any{"items": []any{1, 2}},
		},
		{
			name: "unary operator",
			yaml: `
isNotService:
    args: [name]
    environments: [match]
    expr: 'not (name startsWith "svc-")'
`,
			expr:       `isNotService(event.user)`,
			trueEvent:  map[string]any{"user": "john"},
			falseEvent: map[string]any{"user": "svc-app"},
		},
		{
			name: "array literal",
			yaml: `
isKnownRole:
    args: [role]
    environments: [match]
    expr: 'role in ["admin", "editor", "viewer"]'
`,
			expr:       `isKnownRole(event.role)`,
			trueEvent:  map[string]any{"role": "admin"},
			falseEvent: map[string]any{"role": "hacker"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reg := loadTestRegistry(t, tt.yaml)
			opts, _ := reg.CompileOpts(EnvMatch)
			opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

			program, err := expr.Compile(tt.expr, opts...)
			require.NoError(t, err)

			result, err := expr.Run(program, matchEnv{Event: tt.trueEvent})
			require.NoError(t, err)
			assert.Equal(t, true, result)

			result, err = expr.Run(program, matchEnv{Event: tt.falseEvent})
			require.NoError(t, err)
			assert.Equal(t, false, result)
		})
	}
}

func TestPatcher_CompositionUnsupported(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
isServiceAccount:
    args: [username]
    environments: [match]
    expr: 'isService(username) or username endsWith "$"'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	// Composition is not guaranteed. The patcher inlines the outer call's body, but
	// the newly inlined isService(username) node may or may not be visited depending
	// on ast.Walk ordering. We assert no panic regardless of outcome.
	_, err := expr.Compile(`isServiceAccount(event.user.name)`, opts...)
	_ = err
}

func TestPatcher_WithAggregationEnv(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
highActivity:
    args: [threshold]
    environments: [aggregation]
    expr: 'len(events) > threshold'
`)
	opts, _ := reg.CompileOpts(EnvAggregation)
	opts = append([]expr.Option{expr.Env(aggEnv{})}, opts...)

	program, err := expr.Compile(`highActivity(5)`, opts...)
	require.NoError(t, err)

	events := make([]map[string]any, 10)
	for i := range events {
		events[i] = map[string]any{"i": i}
	}

	result, err := expr.Run(program, aggEnv{Events: events})
	require.NoError(t, err)
	assert.True(t, result.(bool))
	result, err = expr.Run(program, aggEnv{Events: events[:3]})
	require.NoError(t, err)
	assert.False(t, result.(bool))
}

func TestPatcher_MultipleFunctions(t *testing.T) {
	t.Parallel()
	reg := loadTestRegistry(t, `
isService:
    args: [name]
    environments: [match]
    expr: 'name startsWith "svc-"'
isInternal:
    args: [ip]
    environments: [match]
    expr: 'ip startsWith "10." or ip startsWith "192.168."'
`)
	opts, _ := reg.CompileOpts(EnvMatch)
	opts = append([]expr.Option{expr.Env(matchEnv{})}, opts...)

	program, err := expr.Compile(`isService(event.user) and isInternal(event.ip)`, opts...)
	require.NoError(t, err)

	result, err := expr.Run(program, matchEnv{Event: map[string]any{"user": "svc-app", "ip": "10.0.0.1"}})
	require.NoError(t, err)
	assert.True(t, result.(bool))
	result, err = expr.Run(program, matchEnv{Event: map[string]any{"user": "svc-app", "ip": "8.8.8.8"}})
	require.NoError(t, err)
	assert.False(t, result.(bool))
}
