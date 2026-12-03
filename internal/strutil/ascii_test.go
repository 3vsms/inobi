package strutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWildcard(t *testing.T) {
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
		{"Login_Success", "login*success", true},
		{"LOGIN_SUCCESS", "login*success", true},
		{"login_success", "LOGIN*SUCCESS", true},
		{"lo2gin_succ1ess", "LO2G*SUCC1ESS", true},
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
			assert.Equal(t, tt.want, Wildcard(tt.s, tt.pattern))
		})
	}
}
