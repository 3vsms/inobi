package maputil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSetNestedField(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		data   map[string]any
		fields []string
		val    any
		want   map[string]any
	}{
		{
			name:   "flat field",
			data:   map[string]any{},
			fields: []string{"src_ip"},
			val:    "1.2.3.4",
			want:   map[string]any{"src_ip": "1.2.3.4"},
		},
		{
			name:   "nested field",
			data:   map[string]any{},
			fields: []string{"a", "b", "c", "d"},
			val:    42.0,
			want:   map[string]any{"a": map[string]any{"b": map[string]any{"c": map[string]any{"d": 42.0}}}},
		},
		{
			name:   "overwrites existing value",
			data:   map[string]any{"src_ip": "1.1.1.1"},
			fields: []string{"src_ip"},
			val:    "2.2.2.2",
			want:   map[string]any{"src_ip": "2.2.2.2"},
		},
		{
			name:   "path exists but is not a map",
			data:   map[string]any{"user": "admin"},
			fields: []string{"user", "name"},
			val:    "123",
			want:   map[string]any{"user": "admin"},
		},
		{
			name:   "empty fields",
			data:   map[string]any{"user": "admin"},
			fields: []string{},
			val:    "123",
			want:   map[string]any{"user": "admin"},
		},
		{
			name:   "empty field string",
			data:   map[string]any{"user": "admin"},
			fields: []string{""},
			val:    "123",
			want:   map[string]any{"": "123", "user": "admin"},
		},
		{
			name:   "intermediate map already exists",
			data:   map[string]any{"a": map[string]any{"b": map[string]any{}}},
			fields: []string{"a", "b", "c"},
			val:    42.0,
			want:   map[string]any{"a": map[string]any{"b": map[string]any{"c": 42.0}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			SetNestedField(tt.data, tt.fields, tt.val)
			assert.Equal(t, tt.want, tt.data)
		})
	}
}

func TestGetNestedField(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		data  map[string]any
		field []string
		want  any
	}{
		{
			name:  "top-level string",
			data:  map[string]any{"src_ip": "1.2.3.4"},
			field: []string{"src_ip"},
			want:  "1.2.3.4",
		},
		{
			name:  "top-level float64",
			data:  map[string]any{"count": 42.0},
			field: []string{"count"},
			want:  42.0,
		},
		{
			name:  "top-level bool",
			data:  map[string]any{"ok": true},
			field: []string{"ok"},
			want:  true,
		},
		{
			name:  "nested two levels",
			data:  map[string]any{"user": map[string]any{"name": "admin"}},
			field: []string{"user", "name"},
			want:  "admin",
		},
		{
			name: "nested three levels",
			data: map[string]any{
				"a": map[string]any{"b": map[string]any{"c": "deep"}},
			},
			field: []string{"a", "b", "c"},
			want:  "deep",
		},
		{
			name:  "missing top-level key",
			data:  map[string]any{"src_ip": "1.2.3.4"},
			field: []string{"dst_ip"},
			want:  nil,
		},
		{
			name:  "missing intermediate key",
			data:  map[string]any{"user": map[string]any{"name": "admin"}},
			field: []string{"user", "role"},
			want:  nil,
		},
		{
			name:  "intermediate is not a map",
			data:  map[string]any{"user": "admin"},
			field: []string{"user", "name"},
			want:  nil,
		},
		{
			name:  "intermediate is a slice (not a map)",
			data:  map[string]any{"tags": []any{"a", "b"}},
			field: []string{"tags", "0"},
			want:  nil,
		},
		{
			name:  "returns sub-map when path stops at intermediate",
			data:  map[string]any{"user": map[string]any{"name": "admin"}},
			field: []string{"user"},
			want:  map[string]any{"name": "admin"},
		},
		{
			name:  "returns slice value",
			data:  map[string]any{"tags": []any{"a", "b"}},
			field: []string{"tags"},
			want:  []any{"a", "b"},
		},
		{
			name:  "empty field path returns entire map",
			data:  map[string]any{"x": 1},
			field: []string{},
			want:  map[string]any{"x": 1},
		},
		{
			name:  "nil data returns nil",
			data:  nil,
			field: []string{"anything"},
			want:  nil,
		},
		{
			name:  "empty map returns nil",
			data:  map[string]any{},
			field: []string{"missing"},
			want:  nil,
		},
		{
			name:  "key exists with nil value",
			data:  map[string]any{"key": nil},
			field: []string{"key"},
			want:  nil,
		},
		{
			name:  "deeply nested missing key",
			data:  map[string]any{"a": map[string]any{"b": map[string]any{}}},
			field: []string{"a", "b", "c"},
			want:  nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := GetNestedField(tt.data, tt.field)
			assert.Equal(t, tt.want, got)
		})
	}
}
