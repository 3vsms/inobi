package config

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMarshalJSONDurations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		v    any
		want string
	}{
		{"shutdown timeout", Config{ShutdownTimeout: 10 * time.Second}, `"shutdown_timeout":"10s"`},
		{"flush interval", StateConfig{Directory: "s", FlushInterval: 1500 * time.Millisecond}, `{"directory":"s","flush_interval":"1.5s"}`},
		{"zero omitted", StateConfig{Directory: "s"}, `{"directory":"s"}`},
		{"throttle period", ThrottleConfig{Enabled: true, Period: time.Second}, `{"enabled":true,"period":"1s"}`},
		{"http timeout", HTTPOutputConfig{URI: "u", Timeout: 5 * time.Second}, `{"uri":"u","timeout":"5s"}`},
		{"risk ttl", RiskDefaults{TTL: time.Hour}, `{"ttl":"1h0m0s"}`},
		{"nested", Config{Risk: &RiskConfig{Defaults: RiskDefaults{TTL: time.Minute}}}, `"defaults":{"ttl":"1m0s"}`},
		{"secrets stay hidden", KafkaSASLConfig{Username: "u", Password: "p"}, `{"mechanism":"","username":"u"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := json.Marshal(tt.v)
			require.NoError(t, err)
			assert.Contains(t, string(b), tt.want)
		})
	}
}
