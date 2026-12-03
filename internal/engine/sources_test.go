package engine

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3vsms/inobi/internal/config"
)

func TestApplyKafkaAuthTLS(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		tls     *config.ClientTLSConfig
		enabled bool
		skip    bool
		wantErr string
	}{
		{"no tls", nil, false, false, ""},
		{"disabled", &config.ClientTLSConfig{CAFile: "missing.pem"}, false, false, ""},
		{"enabled", &config.ClientTLSConfig{Enabled: true}, true, false, ""},
		{"skip verify", &config.ClientTLSConfig{Enabled: true, SkipVerify: true}, true, true, ""},
		{"missing ca", &config.ClientTLSConfig{Enabled: true, CAFile: "missing.pem"}, false, false, "kafka TLS"},
		{"missing client cert", &config.ClientTLSConfig{Enabled: true, CertFile: "c.pem", KeyFile: "k.pem"}, false, false, "kafka TLS"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := sarama.NewConfig()
			err := applyKafkaAuth(s, tt.tls, nil)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.enabled, s.Net.TLS.Enable)
			if tt.enabled {
				require.NotNil(t, s.Net.TLS.Config)
				assert.Equal(t, tt.skip, s.Net.TLS.Config.InsecureSkipVerify)
				assert.NotZero(t, s.Net.TLS.Config.MinVersion)
			}
		})
	}
}
