package config

import (
	"fmt"
	"os"
	"strings"
)

func expandEnv(s string) (string, error) {
	var missing []string
	expanded := os.Expand(s, func(key string) string {
		name, defaultVal, hasDefault := strings.Cut(key, ":-")
		val, ok := os.LookupEnv(name)
		if ok {
			return val
		}
		if hasDefault {
			return defaultVal
		}
		missing = append(missing, name)
		return ""
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("unresolved environment variables: %s", strings.Join(missing, ", "))
	}
	return expanded, nil
}
