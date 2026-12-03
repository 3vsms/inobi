package engine

import (
	"net/netip"
	"testing"

	"github.com/expr-lang/expr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsGlobalIP(t *testing.T) {
	t.Parallel()
	tests := []struct {
		ip     string
		global bool
	}{
		// IPv4 public
		{"8.8.8.8", true},
		{"1.1.1.1", true},
		{"100.63.255.255", true},
		{"100.128.0.0", true},
		{"169.253.0.1", true},
		{"172.15.255.255", true},
		{"172.32.0.0", true},
		{"192.0.0.9", true},
		{"192.0.0.10", true},
		{"192.0.1.1", true},
		{"192.31.196.1", true},
		{"192.52.193.1", true},
		{"192.175.48.1", true},
		{"192.88.98.1", true},
		{"192.169.0.1", true},
		{"198.17.255.255", true},
		{"198.20.0.0", true},
		{"203.0.114.1", true},
		{"223.255.255.255", true},
		// IPv4 non-global
		{"0.0.0.0", false},
		{"0.1.2.3", false},
		{"10.1.2.3", false},
		{"100.64.0.1", false},
		{"100.127.255.255", false},
		{"127.0.0.1", false},
		{"169.254.1.1", false},
		{"172.16.0.1", false},
		{"172.31.255.255", false},
		{"192.0.0.1", false},
		{"192.0.0.8", false},
		{"192.0.0.11", false},
		{"192.0.0.170", false},
		{"192.0.0.171", false},
		{"192.88.99.2", false},
		{"192.0.2.1", false},
		{"192.88.99.1", false},
		{"192.168.1.1", false},
		{"198.18.0.1", false},
		{"198.19.255.255", false},
		{"198.51.100.1", false},
		{"203.0.113.1", false},
		{"224.0.0.1", false},
		{"239.255.255.255", false},
		{"240.0.0.1", false},
		{"255.255.255.255", false},
		// IPv4-mapped IPv6
		{"::ffff:8.8.8.8", true},
		{"::ffff:10.0.0.1", false},
		{"::ffff:127.0.0.1", false},
		// IPv6 public
		{"2606:4700:4700::1111", true},
		{"2001:4860:4860::8888", true},
		{"64:ff9b::808:808", true},
		{"2001:1::1", true},
		{"2001:3::1", true},
		{"2001:4:112::1", true},
		{"2001:20::1", true},
		{"2001:30::1", true},
		{"2620:4f:8000::1", true},
		// IPv6 non-global
		{"::", false},
		{"::1", false},
		{"64:ff9b:1::1", false},
		{"100::1", false},
		{"100:0:0:1::1", false},
		{"2001::1", false},
		{"2001:1::4", false},
		{"2001:2::1", false},
		{"2001:db8::1", false},
		{"2002:a00:1::1", false},
		{"3fff::1", false},
		{"5f00::1", false},
		{"fc00::1", false},
		{"fd12:3456::1", false},
		{"fe80::1", false},
		{"fe80::1%eth0", false},
		{"fec0::1", false},
		{"ff02::1", false},
		{"ff0e::1", false},
	}
	for _, tt := range tests {
		t.Run(tt.ip, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.global, isGlobalIP(netip.MustParseAddr(tt.ip)))
		})
	}
}

func TestIPExprFunctions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		ip              string
		private, public bool
	}{
		{"8.8.8.8", false, true},
		{"10.0.0.1", true, false},
		{"127.0.0.1", true, false},
		{"100.64.0.1", true, false},
		{"::ffff:10.0.0.1", true, false},
		{"::1", true, false},
		{"2606:4700:4700::1111", false, true},
		{"not-an-ip", false, false},
		{"", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.ip, func(t *testing.T) {
			t.Parallel()
			env := map[string]any{"ip": tt.ip}
			for fn, want := range map[string]bool{"isPrivateIP": tt.private, "isPublicIP": tt.public} {
				prog, err := expr.Compile(fn+"(ip)", append(ipOpts(), expr.Env(env))...)
				require.NoError(t, err)
				got, err := expr.Run(prog, env)
				require.NoError(t, err)
				assert.Equal(t, want, got, fn)
			}
		})
	}
}

func TestIPInCIDRsNormalizesAddr(t *testing.T) {
	t.Parallel()
	tests := []struct {
		expr string
		want bool
	}{
		{`ipInCIDRs("::ffff:10.0.0.1", "10.0.0.0/8")`, true},
		{`ipNotInCIDRs("::ffff:10.0.0.1", "10.0.0.0/8")`, false},
		{`ipInCIDRs("fe80::1%eth0", "fe80::/10")`, true},
		{`ipNotInCIDRs("fe80::1%eth0", "fe80::/10")`, false},
		{`ipInCIDRs("10.0.0.1", "10.0.0.0/8")`, true},
		{`ipInCIDRs("11.0.0.1", "10.0.0.0/8")`, false},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			t.Parallel()
			prog, err := expr.Compile(tt.expr, ipOpts()...)
			require.NoError(t, err)
			got, err := expr.Run(prog, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
