package state

import (
	"strconv"
	"strings"

	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/ruleset"
)

// Key layout:
// - h:<rule id>:<kv key>
// - c:<rule id>:<group>
// - t:<rule id>:<group>
// - r:<entity type>:<entity value>
// - rl:<entity type>:<entity value>
// - s:<source id>
// - w:<rule id>:... (see window.go)
// - m:<name>
//
// Every part except the last is escaped.
const (
	NSKV               = "h"
	NSComposite        = "c"
	NSTimeout          = "t"
	NSRisk             = "r"
	NSRiskAlertedLevel = "rl"
	NSSource           = "s"
	NSWindow           = "w"
	NSMeta             = "m"
)

const keySep = ':'

// Example: "a:b\c" -> "a\:b\\c"
func EscapePart(s string) string {
	if !needsEscape(s) {
		return s
	}
	return string(appendEscaped(make([]byte, 0, len(s)+4), s))
}

func needsEscape(s string) bool {
	return strings.IndexByte(s, keySep) >= 0 || strings.IndexByte(s, '\\') >= 0
}

func appendEscaped(dst []byte, s string) []byte {
	if !needsEscape(s) {
		return append(dst, s...)
	}
	for i := 0; i < len(s); i++ {
		if s[i] == keySep || s[i] == '\\' {
			dst = append(dst, '\\')
		}
		dst = append(dst, s[i])
	}
	return dst
}

// Example: data={"user": "a:b", "port": 22}, fields=[[user] [port]] -> "a\:b:22"
func GroupKey(data map[string]any, fields [][]string) (string, bool) {
	if len(fields) == 1 {
		if s, ok := maputil.GetNestedField(data, fields[0]).(string); ok && !needsEscape(s) {
			return s, true
		}
	}
	var stack [64]byte
	buf, ok := AppendGroupKey(stack[:0], data, fields)
	if !ok {
		return "", false
	}
	return string(buf), true
}

func AppendGroupKey(dst []byte, data map[string]any, fields [][]string) ([]byte, bool) {
	for i := range fields {
		if i > 0 {
			dst = append(dst, keySep)
		}
		var ok bool
		dst, ok = appendScalar(dst, maputil.GetNestedField(data, fields[i]))
		if !ok {
			return dst, false
		}
	}
	return dst, true
}

func appendScalar(dst []byte, v any) ([]byte, bool) {
	switch val := v.(type) {
	case string:
		return appendEscaped(dst, val), true
	case bool:
		return strconv.AppendBool(dst, val), true
	case float64:
		return strconv.AppendFloat(dst, val, 'f', -1, 64), true
	case float32:
		return strconv.AppendFloat(dst, float64(val), 'f', -1, 32), true
	case int:
		return strconv.AppendInt(dst, int64(val), 10), true
	case int8:
		return strconv.AppendInt(dst, int64(val), 10), true
	case int16:
		return strconv.AppendInt(dst, int64(val), 10), true
	case int32:
		return strconv.AppendInt(dst, int64(val), 10), true
	case int64:
		return strconv.AppendInt(dst, val, 10), true
	case uint:
		return strconv.AppendUint(dst, uint64(val), 10), true
	case uint8:
		return strconv.AppendUint(dst, uint64(val), 10), true
	case uint16:
		return strconv.AppendUint(dst, uint64(val), 10), true
	case uint32:
		return strconv.AppendUint(dst, uint64(val), 10), true
	case uint64:
		return strconv.AppendUint(dst, val, 10), true
	default:
		return dst, false
	}
}

func rulePrefix(ns string, rid ruleset.RuleID) []byte {
	b := make([]byte, 0, len(ns)+12)
	return appendRulePrefix(b, ns, rid)
}

func appendRulePrefix(dst []byte, ns string, rid ruleset.RuleID) []byte {
	dst = append(dst, ns...)
	dst = append(dst, keySep)
	dst = strconv.AppendInt(dst, int64(rid), 10)
	return append(dst, keySep)
}

func ruleKey(ns string, rid ruleset.RuleID, tail string) []byte {
	b := make([]byte, 0, len(ns)+len(tail)+12)
	b = appendRulePrefix(b, ns, rid)
	return append(b, tail...)
}

func entityKey(ns, entityType, entityValue string) []byte {
	n := len(ns) + len(entityType) + len(entityValue) + 2
	if needsEscape(entityType) {
		n += strings.Count(entityType, ":") + strings.Count(entityType, `\`)
	}
	b := make([]byte, 0, n)
	b = append(b, ns...)
	b = append(b, keySep)
	b = appendEscaped(b, entityType)
	b = append(b, keySep)
	return append(b, entityValue...)
}

func parseRuleKey(key string) (ns string, rid ruleset.RuleID, tail string, ok bool) {
	ns, rest, ok := strings.Cut(key, string(keySep))
	if !ok {
		return "", 0, "", false
	}
	ridStr, tail, _ := strings.Cut(rest, string(keySep))
	n, err := strconv.Atoi(ridStr)
	if err != nil {
		return "", 0, "", false
	}
	return ns, ruleset.RuleID(n), tail, true
}
