package engine

import "net/netip"

// isGlobalIP reports whether addr is "Globally Reachable"
// - https://www.iana.org/assignments/iana-ipv4-special-registry
// - https://www.iana.org/assignments/iana-ipv6-special-registry
func isGlobalIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	if addr.Is4() {
		return isGlobalIPv4(addr.As4())
	}
	if !addr.IsValid() {
		return false
	}
	addr = addr.WithZone("")
	for _, p := range nonGlobalIPv6 {
		if p.Contains(addr) {
			if p == ietfProtocolAssignmentsV6 {
				for _, e := range globalIETFProtocolV6 {
					if e.Contains(addr) {
						return true
					}
				}
			}
			return false
		}
	}
	return true
}

func isGlobalIPv4(a [4]byte) bool {
	switch a[0] {
	case 0, 10, 127: // loopback
		return false
	case 100: // 100.64.0.0/10
		return a[1]&0xC0 != 64
	case 169: // 169.254.0.0/16
		return a[1] != 254
	case 172: // 172.16.0.0/12
		return a[1]&0xF0 != 16
	case 192:
		switch {
		case a[1] == 168: // 192.168.0.0/16
			return false
		case a[1] == 0 && a[2] == 0: // 192.0.0.0/24
			return a[3] == 9 || a[3] == 10 // PCP / TURN
		case a[1] == 0 && a[2] == 2: // 192.0.2.0/24
			return false
		case a[1] == 88 && a[2] == 99: // 192.88.99.0/24
			return false
		}
	case 198:
		if a[1]&0xFE == 18 { // 198.18.0.0/15
			return false
		}
		if a[1] == 51 && a[2] == 100 { // 198.51.100.0/24
			return false
		}
	case 203:
		if a[1] == 0 && a[2] == 113 { // 203.0.113.0/24
			return false
		}
	}
	// 224.0.0.0/4, 240.0.0.0/4
	return a[0] < 224
}

var ietfProtocolAssignmentsV6 = netip.MustParsePrefix("2001::/23")

var nonGlobalIPv6 = []netip.Prefix{
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("100:0:0:1::/64"),
	ietfProtocolAssignmentsV6,
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("5f00::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("fec0::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

var globalIETFProtocolV6 = []netip.Prefix{
	netip.MustParsePrefix("2001:1::1/128"),
	netip.MustParsePrefix("2001:1::2/128"),
	netip.MustParsePrefix("2001:1::3/128"),
	netip.MustParsePrefix("2001:3::/32"),
	netip.MustParsePrefix("2001:4:112::/48"),
	netip.MustParsePrefix("2001:20::/28"),
	netip.MustParsePrefix("2001:30::/28"),
}
