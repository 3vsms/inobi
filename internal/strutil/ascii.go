// Package strutil provides string helper functions for use in expr environments.
package strutil

import "strings"

func lower(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 32
	}
	return c
}

// Index returns the index of the first case-insensitive occurrence of substr in s, or -1 if not present.
func Index(s, substr string) int {
	if substr == "" {
		return 0
	}
	if len(substr) > len(s) {
		return -1
	}
outer:
	for idx := 0; idx <= len(s)-len(substr); idx++ {
		for subIdx := 0; subIdx < len(substr); subIdx++ {
			if lower(s[idx+subIdx]) != lower(substr[subIdx]) {
				continue outer
			}
		}
		return idx
	}
	return -1
}

func Wildcard(s, pattern string) bool {
	first := true
	for {
		starIdx := strings.IndexByte(pattern, '*')
		if starIdx == -1 {
			if first {
				return len(pattern) == len(s) && Index(s, pattern) == 0
			}
			return len(pattern) <= len(s) && Index(s[len(s)-len(pattern):], pattern) == 0
		}
		segment := pattern[:starIdx]
		pattern = pattern[starIdx+1:]

		if segment == "" {
			first = false
			continue
		}
		found := Index(s, segment)
		if found == -1 {
			return false
		}
		if first && found != 0 {
			return false
		}
		first = false
		s = s[found+len(segment):]
	}
}

func Equal(s, t string) bool {
	return strings.EqualFold(s, t)
}

func HasPrefix(s, prefix string) bool {
	if len(prefix) > len(s) {
		return false
	}
	return strings.EqualFold(s[:len(prefix)], prefix)
}

func HasSuffix(s, suffix string) bool {
	if len(suffix) > len(s) {
		return false
	}
	return strings.EqualFold(s[len(s)-len(suffix):], suffix)
}
