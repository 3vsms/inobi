package litefunc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_Valid(t *testing.T) {
	t.Parallel()
	yaml := `
isServiceAccount:
    args: [username]
    environments: [match, extended_match]
    expr: 'username startsWith "svc-"'
isInternal:
    args: [ip]
    expr: 'ip startsWith "10."'
`
	reg, err := LoadBytes([]byte(yaml))
	require.NoError(t, err)

	names := reg.Names()
	assert.Equal(t, []string{"isInternal", "isServiceAccount"}, names)

	def := reg.Get("isServiceAccount")
	require.NotNil(t, def)
	assert.Equal(t, []string{"username"}, def.Args)
	assert.Equal(t, []Environment{EnvMatch, EnvExtendedMatch}, def.Environments)
	assert.Equal(t, `username startsWith "svc-"`, def.Expr)
}

func TestLoad_DefaultEnvironments(t *testing.T) {
	t.Parallel()
	yaml := `
myFunc:
    args: [x]
    expr: 'x == "test"'
`
	reg, err := LoadBytes([]byte(yaml))
	require.NoError(t, err)

	def := reg.Get("myFunc")
	require.NotNil(t, def)
	assert.Equal(t, []Environment{EnvExtendedMatch}, def.Environments)
}

func TestLoad_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "InvalidYAML",
			yaml:    `{invalid yaml`,
			wantErr: "unmarshal",
		},
		{
			name: "InvalidExprSyntax",
			yaml: `
broken:
    args: [x]
    expr: 'x =='
`,
			wantErr: "parse expr",
		},
		{
			name: "MissingArgs",
			yaml: `
noArgs:
    expr: 'true'
`,
			wantErr: "args must not be empty",
		},
		{
			name: "EmptyArgs",
			yaml: `
emptyArgs:
    args: []
    expr: 'true'
`,
			wantErr: "args must not be empty",
		},
		{
			name: "EmptyExpr",
			yaml: `
noExpr:
    args: [x]
    expr: ''
`,
			wantErr: "expr must not be empty",
		},
		{
			name: "InvalidEnvironment",
			yaml: `
badEnv:
    args: [x]
    environments: [nonexistent]
    expr: 'x == "test"'
`,
			wantErr: "invalid environment",
		},
		{
			name: "DuplicateArgs",
			yaml: `
dupArgs:
    args: [x, x]
    expr: 'x == "test"'
`,
			wantErr: "duplicate arg",
		},
		{
			name: "EmptyArgName",
			yaml: `
emptyArg:
    args: [x, ""]
    expr: 'x == "test"'
`,
			wantErr: "arg name must not be empty",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadBytes([]byte(tt.yaml))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestRegistry_ValidateConflicts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		yaml     string
		existing []string
		wantErr  string
	}{
		{
			name: "BuiltIn",
			yaml: `
len:
    args: [x]
    expr: 'x > 0'
`,
			wantErr: `"len" conflicts`,
		},
		{
			name: "RegisteredFunction",
			yaml: `
debug:
    args: [x]
    expr: 'x == "test"'
`,
			existing: []string{"debug", "isPrivateIP"},
			wantErr:  `"debug" conflicts`,
		},
		{
			name: "NoConflict",
			yaml: `
isServiceAccount:
    args: [x]
    expr: 'x startsWith "svc-"'
`,
			existing: []string{"debug", "isPrivateIP", "kvGet"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reg, err := LoadBytes([]byte(tt.yaml))
			require.NoError(t, err)
			err = reg.ValidateConflicts(tt.existing)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestRegistry_ValidateConflicts_NilRegistry(t *testing.T) {
	t.Parallel()
	var reg *Registry
	assert.NoError(t, reg.ValidateConflicts(nil))
}

func TestRegistry_Names_NilRegistry(t *testing.T) {
	t.Parallel()
	var reg *Registry
	assert.Nil(t, reg.Names())
}

func TestRegistry_Get_NonExistent(t *testing.T) {
	t.Parallel()
	yaml := `
myFunc:
    args: [x]
    expr: 'x == "test"'
`
	reg, err := LoadBytes([]byte(yaml))
	require.NoError(t, err)

	assert.Nil(t, reg.Get("nonexistent"))
}

func TestRegistry_Summary(t *testing.T) {
	t.Parallel()
	yaml := `
isService:
    args: [name]
    expr: 'name startsWith "svc-"'
inRange:
    args: [val, low, high]
    expr: 'val >= low and val <= high'
`
	reg, err := LoadBytes([]byte(yaml))
	require.NoError(t, err)

	summaries := reg.Summary()
	assert.Contains(t, summaries, "inRange(val, low, high)")
	assert.Contains(t, summaries, "isService(name)")
}
