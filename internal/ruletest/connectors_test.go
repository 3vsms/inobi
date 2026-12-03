package ruletest

import (
	"encoding/json"
	"testing"

	"github.com/goccy/go-yaml"
)

func TestCompareExpectedFields(t *testing.T) {
	alert := `{"n": 4, "neg": -5, "s": "x", "list": ["a", "b"], "nums": [1, 2], "m": {"k": [{"x": 1}]}}`
	tests := []struct {
		name string
		want string
		ok   bool
	}{
		{"uint", "n: 4", true},
		{"negative int", "neg: -5", true},
		{"string", "s: x", true},
		{"string list", "list: [a, b]", true},
		{"string list order", "list: [b, a]", false},
		{"int list", "nums: [1, 2]", true},
		{"nested list of maps", "m: {k: [{x: 1}]}", true},
		{"nested mismatch", "m: {k: [{x: 2}]}", false},
		{"missing field", "nope: 1", false},
		{"expected map got scalar", "s: {a: 1}", false},
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(alert), &got); err != nil {
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var want map[string]any
			if err := yaml.Unmarshal([]byte(tt.want), &want); err != nil {
				t.Fatal(err)
			}
			reason := compareExpectedFields(want, got)
			if (reason == "") != tt.ok {
				t.Errorf("ok=%v, reason=%q", tt.ok, reason)
			}
		})
	}
}
