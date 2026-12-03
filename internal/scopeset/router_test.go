package scopeset

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustCompile(t *testing.T, scopes []rawScope) *Router {
	t.Helper()
	r, err := compile(scopes)
	require.NoError(t, err)
	return r
}

func TestRouter_Route(t *testing.T) {
	t.Parallel()

	type routeCase struct {
		name  string
		input string
		want  string
	}

	tests := []struct {
		name   string
		scopes []rawScope
		cases  []routeCase
	}{
		{
			"parent and child scopes",
			[]rawScope{
				{Name: "auth", Field: "event", Prefix: "login_"},
				{Name: "auth-success", Parent: "auth", Field: "event", Equals: "login_success"},
				{Name: "auth-failure", Parent: "auth", Field: "event", Equals: "login_failure"},
				{Name: "network", Field: "event", Prefix: "network_"},
			},
			[]routeCase{
				{"parent matches, child matches", `{"event":"login_success"}`, "auth-success"},
				{"parent matches, other child matches", `{"event":"login_failure"}`, "auth-failure"},
				{"parent matches, no child matches", `{"event":"login_other"}`, "auth"},
				{"other root matches", `{"event":"network_traffic"}`, "network"},
				{"no match", `{"event":"process_start"}`, ""},
				{"missing field", `{}`, ""},
			},
		},
		{
			"exists operator",
			[]rawScope{
				{Name: "with-channel", Field: "channel", Exists: new(true)},
				{Name: "no-channel", Field: "channel", Exists: new(false)},
			},
			[]routeCase{
				{"field present", `{"channel":"Security"}`, "with-channel"},
				{"field absent", `{"event":"login"}`, "no-channel"},
			},
		},
		{
			"wildcard",
			[]rawScope{
				{Name: "win", Field: "decoder", Wildcard: "win*"},
			},
			[]routeCase{
				{"lowercase match", `{"decoder":"windows"}`, "win"},
				{"uppercase match (case-insensitive)", `{"decoder":"WINDOWS"}`, "win"},
				{"no match", `{"decoder":"linux"}`, ""},
			},
		},
		{
			"gjson paths",
			[]rawScope{
				{Name: "nested", Field: "agent.type", Equals: "winlogbeat"},
				{Name: "deep", Field: "winlog.event_data.SubjectUserName", Equals: "admin"},
				{Name: "array-index", Field: "tags.0", Equals: "windows"},
				{Name: "array-query", Field: "tags.#(name==\"sec\")", Exists: new(true)},
			},
			[]routeCase{
				{"nested match", `{"agent":{"type":"winlogbeat"}}`, "nested"},
				{"nested no match", `{"agent":{"type":"filebeat"}}`, ""},
				{"deep match", `{"winlog":{"event_data":{"SubjectUserName":"admin"}}}`, "deep"},
				{"deep no match", `{"winlog":{"event_data":{"SubjectUserName":"user"}}}`, ""},
				{"array index match", `{"tags":["windows","security"]}`, "array-index"},
				{"array index no match", `{"tags":["linux","security"]}`, ""},
				{"array query match", `{"tags":[{"name":"sec"},{"name":"other"}]}`, "array-query"},
				{"array query no match", `{"tags":[{"name":"other"}]}`, ""},
			},
		},
		{
			"case sensitive equals",
			[]rawScope{
				{Name: "exact", Field: "channel", Equals: "Security", CaseSensitive: true},
			},
			[]routeCase{
				{"exact case", `{"channel":"Security"}`, "exact"},
				{"lowercase", `{"channel":"security"}`, ""},
				{"uppercase", `{"channel":"SECURITY"}`, ""},
			},
		},
		{
			"case sensitive wildcard",
			[]rawScope{
				{Name: "win", Field: "decoder", Wildcard: "Win*", CaseSensitive: true},
			},
			[]routeCase{
				{"matching case", `{"decoder":"Windows"}`, "win"},
				{"lowercase", `{"decoder":"windows"}`, ""},
				{"uppercase", `{"decoder":"WINDOWS"}`, ""},
			},
		},
		{
			"DFS order",
			[]rawScope{
				{Name: "auth", Field: "event", Prefix: "login_"},
				{Name: "auth-success", Parent: "auth", Field: "event", Equals: "login_success"},
			},
			[]routeCase{
				{"parent only", `{"event":"login_other"}`, "auth"},
				{"child match", `{"event":"login_success"}`, "auth-success"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := mustCompile(t, tt.scopes)
			for _, tc := range tt.cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					assert.Equal(t, tc.want, r.Route(tc.input))
				})
			}
		})
	}
}

func TestWildcardExact(t *testing.T) {
	t.Parallel()
	tests := []struct {
		s       string
		pattern string
		want    bool
	}{
		{"login_success", "login_success", true},
		{"login_success", "login_faiure", false},
		{"login_success", "login_succes", false},
		{"login_success", "ogin_success", false},
		{"login_success", "*", true},
		{"login_success", "login*", true},
		{"login_success", "*success", true},
		{"login_success", "login*success", true},
		{"login_success", "login*failure", false},
		{"login_success", "logout*success", false},
		{"login_success", "login*succes", false},
		{"login_success", "login*ucc", false},
		{"login_success", "log*n*cess", true},
		{"login_success", "log*n_*ess", true},
		{"login_success", "log*x*cess", false},
		{"login_success", "*login*success*", true},
		{"login_success", "**", true},
		{"login_success", "*login*", true},
		{"Login_Success", "login*success", false},
		{"LOGIN_SUCCESS", "login*success", false},
		{"login_success", "LOGIN*SUCCESS", false},
		{"lo2gin_succ1ess", "LO2G*SUCC1ESS", false},
		{"", "*", true},
		{"", "**", true},
		{"", "", true},
		{"", "a", false},
		{"", "*a*", false},
		{"hi", "hello*world", false},
		{"hi", "hi*there", false},
		{"anything goes here", "*goes*", true},
		{"anything goes here", "*missing*", false},
	}

	for _, tt := range tests {
		t.Run(tt.pattern+"|"+tt.s, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, wildcardExact(tt.s, tt.pattern))
		})
	}
}

func TestRouter_HasScope(t *testing.T) {
	t.Parallel()
	scopes := []rawScope{
		{Name: "auth", Field: "event", Prefix: "login_"},
	}
	r := mustCompile(t, scopes)

	assert.True(t, r.HasScope("auth"))
	assert.False(t, r.HasScope("unknown"))
}

func TestCompile_ValidationErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		scopes []rawScope
		errMsg string
	}{
		{
			"cycle detected",
			[]rawScope{
				{Name: "a", Parent: "b", Field: "f", Equals: "x"},
				{Name: "b", Parent: "a", Field: "f", Equals: "y"},
			},
			"cycle",
		},
		{
			"duplicate name",
			[]rawScope{
				{Name: "auth", Field: "event", Equals: "login"},
				{Name: "auth", Field: "event", Equals: "logout"},
			},
			"duplicate",
		},
		{
			"no filter operator",
			[]rawScope{
				{Name: "empty", Field: "event"},
			},
			"must define exactly one filter operator",
		},
		{
			"multiple filter operators",
			[]rawScope{
				{Name: "multi", Field: "event", Equals: "x", Contains: "y"},
			},
			"only one filter operator is allowed",
		},
		{
			"unknown parent",
			[]rawScope{
				{Name: "child", Parent: "missing", Field: "event", Equals: "x"},
			},
			"unknown parent",
		},
		{
			"self parent",
			[]rawScope{
				{Name: "self", Parent: "self", Field: "event", Equals: "x"},
			},
			"parent cannot reference itself",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := compile(tt.scopes)
			assert.ErrorContains(t, err, tt.errMsg)
		})
	}
}
