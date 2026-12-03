package strutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStrDist(t *testing.T) {
	t.Parallel()
	tests := []struct {
		s, t string
		want int
	}{
		{"", "", 0},
		{"a", "", 1},
		{"", "a", 1},
		{"admin", "admin", 0},
		{"admin", "adm1n", 1},
		{"admin", "admn", 1},
		{"admin", "adamin", 1},
		{"admin", "adimn", 1},
		{"ab", "ba", 1},
		{"svchost", "svch0st", 1},
		{"lsass", "lsas5", 1},
		{"google.com", "g00gle.com", 2},
		{"paypal.com", "paypa1.com", 1},
		{"administrator", "administrator", 0},
		{"administrator", "adm1nistrator", 1},
		{"kitten", "sitting", 3},
		{"saturday", "sunday", 3},
		{"Admin", "admin", 1},
		{"ADMIN", "admin", 5},
		{"cafe", "café", 1},
		{"naive", "naïve", 1},
		{"resume", "résumé", 2},
		{"admin", "аdmin", 1},
	}

	for _, tt := range tests {
		t.Run(tt.s+"|"+tt.t, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, StrDist(tt.s, tt.t))
			assert.Equal(t, tt.want, StrDist(tt.t, tt.s))
		})
	}
}
