package state

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		data   map[string]any
		fields [][]string
		want   string
		wantOK bool
	}{
		{
			name:   "single field",
			data:   map[string]any{"some": "field", "irrelevant": "string"},
			fields: [][]string{{"some"}},
			want:   "field",
			wantOK: true,
		},
		{
			name:   "multiple fields",
			data:   map[string]any{"some": "field", "irrelevant": "string", "relevant": "3", "asd": "test"},
			fields: [][]string{{"some"}, {"relevant"}, {"asd"}},
			want:   "field:3:test",
			wantOK: true,
		},
		{
			name:   "basic JSON types",
			data:   map[string]any{"string": "value", "float64": 1.1, "bool": true},
			fields: [][]string{{"string"}, {"float64"}, {"bool"}},
			want:   "value:1.1:true",
			wantOK: true,
		},
		{
			name:   "integer types",
			data:   map[string]any{"int": 5, "int64": int64(-7), "uint8": uint8(9)},
			fields: [][]string{{"int"}, {"int64"}, {"uint8"}},
			want:   "5:-7:9",
			wantOK: true,
		},
		{
			name:   "whole float formats like int",
			data:   map[string]any{"f": 5.0},
			fields: [][]string{{"f"}},
			want:   "5",
			wantOK: true,
		},
		{
			name:   "no fields",
			data:   map[string]any{"some": "field"},
			fields: [][]string{},
			want:   "",
			wantOK: true,
		},
		{
			name:   "empty string is a value",
			data:   map[string]any{"some": ""},
			fields: [][]string{{"some"}},
			want:   "",
			wantOK: true,
		},
		{
			name:   "separator is escaped",
			data:   map[string]any{"a": "x:y", "b": "z"},
			fields: [][]string{{"a"}, {"b"}},
			want:   `x\:y:z`,
			wantOK: true,
		},
		{
			name:   "escape character is escaped",
			data:   map[string]any{"a": `x\`, "b": "z"},
			fields: [][]string{{"a"}, {"b"}},
			want:   `x\\:z`,
			wantOK: true,
		},
		{
			name:   "map is unsupported",
			data:   map[string]any{"map": map[string]any{"1": 1}},
			fields: [][]string{{"map"}},
		},
		{
			name:   "slice is unsupported",
			data:   map[string]any{"slice": []any{3, 4}},
			fields: [][]string{{"slice"}},
		},
		{
			name:   "nil value",
			data:   map[string]any{"some": nil},
			fields: [][]string{{"some"}},
		},
		{
			name:   "one missing field in multiple",
			data:   map[string]any{"some": "field", "asd": "test"},
			fields: [][]string{{"some"}, {"doesntExist"}, {"asd"}},
		},
		{
			name:   "single field and its missing",
			data:   map[string]any{"some": "field"},
			fields: [][]string{{"doesntExist"}},
		},
		{
			name: "nested field",
			data: map[string]any{
				"a": map[string]any{"b": map[string]any{"c": "deep"}},
			},
			fields: [][]string{{"a", "b", "c"}},
			want:   "deep",
			wantOK: true,
		},
		{
			name: "multiple nested fields",
			data: map[string]any{
				"user": map[string]any{"name": "admin"},
				"src":  map[string]any{"ip": "1.2.3.4"},
			},
			fields: [][]string{{"user", "name"}, {"src", "ip"}},
			want:   "admin:1.2.3.4",
			wantOK: true,
		},
		{
			name:   "missing intermediate nested field",
			data:   map[string]any{"user": map[string]any{"name": "admin"}},
			fields: [][]string{{"user", "doesntExist"}},
		},
		{
			name:   "nested field not a map",
			data:   map[string]any{"user": "notamap"},
			fields: [][]string{{"user", "name"}},
		},
		{
			name: "mix of flat and nested fields",
			data: map[string]any{
				"src_ip": "1.2.3.4",
				"user":   map[string]any{"name": "admin"},
			},
			fields: [][]string{{"src_ip"}, {"user", "name"}},
			want:   "1.2.3.4:admin",
			wantOK: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := GroupKey(tt.data, tt.fields)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGroupKeyCollisions(t *testing.T) {
	t.Parallel()
	fields := [][]string{{"a"}, {"b"}}
	pairs := []struct {
		name string
		x, y map[string]any
	}{
		{"separator", map[string]any{"a": "x:y", "b": "z"}, map[string]any{"a": "x", "b": "y:z"}},
		{"escape char", map[string]any{"a": `x\`, "b": "z"}, map[string]any{"a": "x", "b": `\z`}},
		{"escaped separator", map[string]any{"a": `x\:`, "b": "z"}, map[string]any{"a": `x\`, "b": ":z"}},
	}
	for _, p := range pairs {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			kx, okx := GroupKey(p.x, fields)
			ky, oky := GroupKey(p.y, fields)
			assert.True(t, okx)
			assert.True(t, oky)
			assert.NotEqual(t, kx, ky)
		})
	}
}

func TestGroupKeyNumberAndStringEqual(t *testing.T) {
	t.Parallel()
	fields := [][]string{{"v"}}
	a, _ := GroupKey(map[string]any{"v": 1}, fields)
	b, _ := GroupKey(map[string]any{"v": 1.0}, fields)
	c, _ := GroupKey(map[string]any{"v": "1"}, fields)
	assert.Equal(t, a, b)
	assert.Equal(t, a, c)
}

func TestGroupKeyMatchesAppend(t *testing.T) {
	t.Parallel()
	data := map[string]any{"a": "x:y", "b": 1.5, "c": `back\slash`}
	fields := [][]string{{"a"}, {"b"}, {"c"}}
	s, ok := GroupKey(data, fields)
	require.True(t, ok)
	b, ok := AppendGroupKey([]byte("prefix:"), data, fields)
	require.True(t, ok)
	assert.Equal(t, "prefix:"+s, string(b))
}

func TestEscapePart(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "plain", EscapePart("plain"))
	assert.Equal(t, `a\:b\\c`, EscapePart(`a:b\c`))
}

func TestRuleKey(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "c:42:a\\:b:c", string(ruleKey(NSComposite, 42, `a\:b:c`)))
	assert.Equal(t, "h:1:", string(rulePrefix(NSKV, 1)))

	ns, rid, tail, ok := parseRuleKey("h:12:free:form:key")
	require.True(t, ok)
	assert.Equal(t, NSKV, ns)
	assert.EqualValues(t, 12, rid)
	assert.Equal(t, "free:form:key", tail)

	_, _, _, ok = parseRuleKey("r:user:alice")
	assert.False(t, ok, "risk keys have no rule ID")
}

func TestEntityKeyCollisions(t *testing.T) {
	t.Parallel()
	// Before escaping, both of these were "r:user:a:b".
	a := entityKey(NSRisk, "user", "a:b")
	b := entityKey(NSRisk, "user:a", "b")
	assert.NotEqual(t, string(a), string(b))
	assert.Equal(t, "r:user:a:b", string(a), "plain entity types keep the old layout")
	assert.Equal(t, `r:user\:a:b`, string(b))
}
