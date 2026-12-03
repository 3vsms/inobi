package engine

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/3vsms/inobi/internal/maputil"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/strutil"
	"github.com/3vsms/inobi/udf"
	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/conf"
)

type matchEnv struct {
	Event map[string]any `expr:"event"`
}

type normalizeEnv struct {
	Value string `expr:"value"`
}

type extMatchEnv struct {
	Event    map[string]any        `expr:"event"`
	Local    map[string]any        `expr:"local"`
	UDF      *udf.UDF              `expr:"udf"`
	Project  func(any, string) any `expr:"project"`
	LocalSet func(any, string) any `expr:"setLocal"`
}

type aggregationEnv struct {
	Events []map[string]any `expr:"events"`
	UDF    *udf.UDF         `expr:"udf"`
}

type projectionEnv struct {
	Events  []map[string]any      `expr:"events"`
	UDF     *udf.UDF              `expr:"udf"`
	Project func(any, string) any `expr:"project"`
}

func (de *DetectionEngine) logOpts() []expr.Option {
	return []expr.Option{
		expr.Function("logDebug", func(params ...any) (any, error) {
			if de.Logger == nil || !de.Logger.Enabled(context.Background(), slog.LevelDebug) {
				return true, nil
			}
			de.Logger.Debug(fmt.Sprintf(params[0].(string), params[1:]...))
			return true, nil
		}, new(func(string, ...any) bool)),
	}
}

func caseOpts() []expr.Option {
	return []expr.Option{
		expr.Function("iEqual", func(params ...any) (any, error) {
			return strutil.Equal(params[0].(string), params[1].(string)), nil
		}, new(func(string, string) bool)),
		expr.Function("iHasPrefix", func(params ...any) (any, error) {
			return strutil.HasPrefix(params[0].(string), params[1].(string)), nil
		}, new(func(string, string) bool)),
		expr.Function("iHasSuffix", func(params ...any) (any, error) {
			return strutil.HasSuffix(params[0].(string), params[1].(string)), nil
		}, new(func(string, string) bool)),
		expr.Function("iContains", func(params ...any) (any, error) {
			return strutil.Index(params[0].(string), params[1].(string)) != -1, nil
		}, new(func(string, string) bool)),
		expr.Function("iWildcard", func(params ...any) (any, error) {
			return strutil.Wildcard(params[0].(string), params[1].(string)), nil
		}, new(func(string, string) bool)),
	}
}

func ipOpts() []expr.Option {
	return []expr.Option{
		expr.Function("isValidIP", func(params ...any) (any, error) {
			_, err := netip.ParseAddr(params[0].(string))
			return err == nil, nil
		}, new(func(string) bool)),
		expr.Function("isPrivateIP", func(params ...any) (any, error) {
			addr, err := netip.ParseAddr(params[0].(string))
			if err != nil {
				return false, nil
			}
			return !isGlobalIP(addr), nil
		}, new(func(string) bool)),
		expr.Function("isPublicIP", func(params ...any) (any, error) {
			addr, err := netip.ParseAddr(params[0].(string))
			if err != nil {
				return false, nil
			}
			return isGlobalIP(addr), nil
		}, new(func(string) bool)),
		expr.Function("ipInCIDRs", func(params ...any) (any, error) {
			addr, err := netip.ParseAddr(params[0].(string))
			if err != nil {
				return false, nil
			}
			addr = addr.Unmap().WithZone("")
			for i := 1; i < len(params); i++ {
				prefix, err := netip.ParsePrefix(params[i].(string))
				if err != nil {
					continue
				}
				if prefix.Contains(addr) {
					return true, nil
				}
			}
			return false, nil
		}, new(func(string, ...string) bool)),
		expr.Function("ipNotInCIDRs", func(params ...any) (any, error) {
			addr, err := netip.ParseAddr(params[0].(string))
			if err != nil {
				return false, nil
			}
			addr = addr.Unmap().WithZone("")
			for i := 1; i < len(params); i++ {
				prefix, err := netip.ParsePrefix(params[i].(string))
				if err != nil {
					continue
				}
				if prefix.Contains(addr) {
					return false, nil
				}
			}
			return true, nil
		}, new(func(string, ...string) bool)),
	}
}

func mapOpts() []expr.Option {
	return []expr.Option{
		expr.Function("getPath", func(params ...any) (any, error) {
			m, ok := params[0].(map[string]any)
			if !ok {
				return nil, nil
			}
			return maputil.GetNestedField(m, strings.Split(params[1].(string), ".")), nil
		}, new(func(map[string]any, string) any)),
	}
}

func geoOpts() []expr.Option {
	return []expr.Option{
		expr.Function("geoDistance", func(params ...any) (any, error) {
			lat1, lon1 := params[0].(float64), params[1].(float64)
			lat2, lon2 := params[2].(float64), params[3].(float64)
			const earthR = 6371.0
			dLat := (lat2 - lat1) * math.Pi / 180
			dLon := (lon2 - lon1) * math.Pi / 180
			a := math.Sin(dLat/2)*math.Sin(dLat/2) +
				math.Cos(lat1*math.Pi/180)*math.Cos(lat2*math.Pi/180)*
					math.Sin(dLon/2)*math.Sin(dLon/2)
			return earthR * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a)), nil
		}, new(func(float64, float64, float64, float64) float64)),
	}
}

// engineOpts returns compile options that need engine state but not a per-rule namespace.
func (de *DetectionEngine) engineOpts() []expr.Option {
	return []expr.Option{
		expr.Function("geoIP", func(params ...any) (any, error) {
			if de.geoip == nil {
				return nil, nil
			}
			ip, err := netip.ParseAddr(params[0].(string))
			if err != nil {
				return nil, nil
			}
			record, err := de.geoip.City(ip)
			if err != nil || !record.HasData() {
				return nil, nil
			}
			result := map[string]any{
				"country":  record.Country.ISOCode,
				"timezone": record.Location.TimeZone,
				"lat":      nil,
				"lon":      nil,
				"acc":      nil,
			}
			if record.Location.HasCoordinates() {
				result["lat"] = *record.Location.Latitude
				result["lon"] = *record.Location.Longitude
				result["acc"] = float64(record.Location.AccuracyRadius)
			}
			return result, nil
		}, new(func(string) map[string]any)),
		expr.Function("isRiskLow", func(params ...any) (any, error) {
			return riskLevelAtLeast(de, params[0].(string), params[1].(string), "low"), nil
		}, new(func(string, string) bool)),
		expr.Function("isRiskMedium", func(params ...any) (any, error) {
			return riskLevelAtLeast(de, params[0].(string), params[1].(string), "medium"), nil
		}, new(func(string, string) bool)),
		expr.Function("isRiskHigh", func(params ...any) (any, error) {
			return riskLevelAtLeast(de, params[0].(string), params[1].(string), "high"), nil
		}, new(func(string, string) bool)),
		expr.Function("isRiskCritical", func(params ...any) (any, error) {
			return riskLevelAtLeast(de, params[0].(string), params[1].(string), "critical"), nil
		}, new(func(string, string) bool)),
		expr.Function("riskLevel", func(params ...any) (any, error) {
			re := de.riskEngine
			if re == nil {
				return "", nil
			}
			result, err := re.ledger.score(params[0].(string), params[1].(string), re.rules)
			if err != nil {
				return "", nil
			}
			thresholds, ok := re.thresholds[params[0].(string)]
			if !ok {
				return "", nil
			}
			return resolveLevelRaw(result.Total, thresholds), nil
		}, new(func(string, string) string)),
		expr.Function("riskScore", func(params ...any) (any, error) {
			re := de.riskEngine
			if re == nil {
				return 0.0, nil
			}
			result, err := re.ledger.score(params[0].(string), params[1].(string), re.rules)
			if err != nil {
				return 0.0, nil
			}
			return result.Total, nil
		}, new(func(string, string) float64)),
		expr.Function("riskRules", func(params ...any) (any, error) {
			re := de.riskEngine
			if re == nil {
				return nil, nil
			}
			result, err := re.ledger.score(params[0].(string), params[1].(string), re.rules)
			if err != nil {
				return nil, nil
			}
			seen := make(map[ruleset.RuleID]struct{})
			var ids []int
			for _, c := range result.Contributions {
				if _, ok := seen[c.RuleID]; !ok {
					seen[c.RuleID] = struct{}{}
					ids = append(ids, int(c.RuleID))
				}
			}
			return ids, nil
		}, new(func(string, string) []int)),
	}
}

func parseOpts() []expr.Option {
	return []expr.Option{
		expr.Function("parsePath", func(params ...any) (any, error) {
			path := params[0].(string)
			directory := ""
			if idx := strings.LastIndexAny(path, `/\`); idx != -1 {
				directory = path[:idx]
				path = path[idx+1:]
			}
			ads := ""
			if idx := strings.Index(path, ":"); idx != -1 {
				ads = path[idx+1:]
				path = path[:idx]
			}
			ext := ""
			if idx := strings.LastIndex(path, "."); idx > 0 {
				ext = path[idx+1:]
			}
			return map[string]string{
				"directory": directory,
				"filename":  path,
				"extension": ext,
				"ads":       ads,
			}, nil
		}, new(func(string) map[string]string)),
		expr.Function("parseURL", func(params ...any) (any, error) {
			p, err := url.Parse(params[0].(string))
			if err != nil {
				return nil, nil
			}
			res := map[string]string{
				"scheme":   p.Scheme,
				"host":     p.Hostname(),
				"port":     p.Port(),
				"path":     p.Path,
				"user":     p.User.Username(),
				"password": "",
			}
			res["password"], _ = p.User.Password()
			return res, nil
		}, new(func(string) map[string]string)),
	}
}

func strOpts() []expr.Option {
	return []expr.Option{
		expr.Function("strFormat", func(params ...any) (any, error) {
			return fmt.Sprintf(params[0].(string), params[1:]...), nil
		}, new(func(string, ...any) string)),
		expr.Function("fromHex", func(params ...any) (any, error) {
			b, err := hex.DecodeString(params[0].(string))
			if err != nil {
				return "", nil
			}
			return string(b), nil
		}, new(func(string) string)),
		expr.Function("strDist", func(params ...any) (any, error) {
			return strutil.StrDist(params[0].(string), params[1].(string)), nil
		}, new(func(string, string) int)),
	}
}

// kvOpts returns compile options for KV operations scoped to a specific rule namespace.
func (de *DetectionEngine) kvOpts(rid ruleset.RuleID) []expr.Option {
	kv := de.state.KV(rid)
	return []expr.Option{
		expr.Function("kvGet", func(params ...any) (any, error) {
			val, err := kv.Get(params[0].(string))
			if err != nil {
				return nil, nil
			}
			return val, nil
		}, new(func(string) any)),
		expr.Function("kvSet", func(params ...any) (any, error) {
			return kv.Set(params[0].(string), params[1], params[2].(time.Duration)) == nil, nil
		}, new(func(string, any, time.Duration) bool)),
		expr.Function("kvExists", func(params ...any) (any, error) {
			exists, err := kv.Exists(params[0].(string))
			if err != nil {
				return false, nil
			}
			return exists, nil
		}, new(func(string) bool)),
		expr.Function("kvDelete", func(params ...any) (any, error) {
			return kv.Delete(params[0].(string)) == nil, nil
		}, new(func(string) bool)),
		expr.Function("kvAdd", func(params ...any) (any, error) {
			newValue, err := kv.Add(params[0].(string), params[1], params[2].(time.Duration))
			if err != nil {
				return 0.0, nil
			}
			return newValue, nil
		}, new(func(string, any, time.Duration) float64)),
		expr.Function("kvSwap", func(params ...any) (any, error) {
			old, err := kv.Swap(params[0].(string), params[1], params[2].(time.Duration))
			if err != nil {
				return nil, nil
			}
			return old, nil
		}, new(func(string, any, time.Duration) any)),
	}
}

func arrayOpts() []expr.Option {
	return []expr.Option{
		expr.Function("minVal", func(params ...any) (any, error) {
			arr := params[0].([]any)
			if len(arr) == 0 {
				return 0.0, nil
			}
			smallest := toFloat64(arr[0])
			for _, v := range arr[1:] {
				f := toFloat64(v)
				if f < smallest {
					smallest = f
				}
			}
			return smallest, nil
		}, new(func([]any) float64)),
		expr.Function("maxVal", func(params ...any) (any, error) {
			arr := params[0].([]any)
			if len(arr) == 0 {
				return 0.0, nil
			}
			largest := toFloat64(arr[0])
			for _, v := range arr[1:] {
				f := toFloat64(v)
				if f > largest {
					largest = f
				}
			}
			return largest, nil
		}, new(func([]any) float64)),
	}
}

func toFloat64(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	case int64:
		return float64(n)
	default:
		return 0
	}
}

func matchCompileOpts() []expr.Option {
	return slices.Concat(caseOpts(), ipOpts())
}

func extMatchCompileOpts() []expr.Option {
	return slices.Concat(matchCompileOpts(), geoOpts(), parseOpts(), strOpts(), arrayOpts(), mapOpts())
}

func aggCompileOpts() []expr.Option {
	return slices.Concat(arrayOpts(), mapOpts())
}

func projCompileOpts() []expr.Option {
	return slices.Concat(arrayOpts(), mapOpts())
}

func namesFromOpts(opts ...expr.Option) []string {
	c := conf.CreateNew()
	for _, opt := range opts {
		opt(c)
	}
	names := make([]string, 0, len(c.Functions))
	for name := range c.Functions {
		names = append(names, name)
	}
	return names
}

func (de *DetectionEngine) registeredSymbolNames() []string {
	names := namesFromOpts(slices.Concat(
		caseOpts(), ipOpts(), geoOpts(), de.logOpts(),
		de.engineOpts(), parseOpts(), strOpts(), arrayOpts(), mapOpts(), de.kvOpts(0),
	)...)
	t := reflect.TypeFor[*udf.UDF]()
	for m := range t.Methods() {
		if m.Name != "Init" {
			names = append(names, m.Name)
		}
	}
	names = append(names, envVarNames()...)
	return names
}

var envTypes = []reflect.Type{
	reflect.TypeFor[matchEnv](),
	reflect.TypeFor[normalizeEnv](),
	reflect.TypeFor[extMatchEnv](),
	reflect.TypeFor[aggregationEnv](),
	reflect.TypeFor[projectionEnv](),
}

func envVarNames() []string {
	seen := make(map[string]struct{})
	var names []string
	for _, t := range envTypes {
		for f := range t.Fields() {
			tag := f.Tag.Get("expr")
			if tag == "" {
				continue
			}
			if _, ok := seen[tag]; ok {
				continue
			}
			seen[tag] = struct{}{}
			names = append(names, tag)
		}
	}
	return names
}

func riskLevelAtLeast(de *DetectionEngine, entityType, entityValue, minLevel string) bool {
	re := de.riskEngine
	if re == nil {
		return false
	}
	result, err := re.ledger.score(entityType, entityValue, re.rules)
	if err != nil {
		return false
	}
	thresholds, ok := re.thresholds[entityType]
	if !ok {
		return false
	}
	level := resolveLevelRaw(result.Total, thresholds)
	if level == "" {
		return false
	}
	return levelRank[level] >= levelRank[minLevel]
}
