package scopeset

import (
	"strings"

	"github.com/tidwall/gjson"

	"github.com/3vsms/inobi/internal/strutil"
)

type routeNode struct {
	name          string
	field         string
	op            filterOp
	value         string
	caseSensitive bool
	skip          int // index to jump to if this node's filter doesn't match
}

func (n *routeNode) matches(raw string) bool {
	if n.op == opExists {
		return gjson.Get(raw, n.field).Exists() == (n.value == "true")
	}
	val := gjson.Get(raw, n.field).String()
	if n.caseSensitive {
		switch n.op {
		case opEquals:
			return val == n.value
		case opContains:
			return strings.Contains(val, n.value)
		case opPrefix:
			return strings.HasPrefix(val, n.value)
		case opSuffix:
			return strings.HasSuffix(val, n.value)
		case opWildcard:
			return wildcardExact(val, n.value)
		}
		return false
	}
	switch n.op {
	case opEquals:
		return strutil.Equal(val, n.value)
	case opContains:
		return strutil.Index(val, n.value) != -1
	case opPrefix:
		return strutil.HasPrefix(val, n.value)
	case opSuffix:
		return strutil.HasSuffix(val, n.value)
	case opWildcard:
		return strutil.Wildcard(val, n.value)
	}
	return false
}

func wildcardExact(s, pattern string) bool {
	first := true
	for {
		starIdx := strings.IndexByte(pattern, '*')
		if starIdx == -1 {
			if first {
				return s == pattern
			}
			return strings.HasSuffix(s, pattern)
		}
		segment := pattern[:starIdx]
		pattern = pattern[starIdx+1:]
		if segment == "" {
			first = false
			continue
		}
		found := strings.Index(s, segment)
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

// Router routes raw JSON events to a scope name using a pre-compiled flat slice.
// The deepest matching node in the scope tree wins.
type Router struct {
	nodes []routeNode
	names map[string]struct{}
}

// Route returns the name of the deepest matching scope node, or "" if none match.
func (r *Router) Route(raw string) string {
	result := ""
	i := 0
	for i < len(r.nodes) {
		n := &r.nodes[i]
		if n.matches(raw) {
			result = n.name
			i++
		} else {
			i = n.skip
		}
	}
	return result
}

// HasScope reports whether the named scope exists in this router.
func (r *Router) HasScope(name string) bool {
	_, ok := r.names[name]
	return ok
}

// ScopeNames returns all scope names defined in this router.
func (r *Router) ScopeNames() []string {
	names := make([]string, 0, len(r.names))
	for name := range r.names {
		names = append(names, name)
	}
	return names
}

type treeNode struct {
	raw      rawScope
	children []*treeNode
}

func compile(raws []rawScope) (*Router, error) {
	if err := validateRaws(raws); err != nil {
		return nil, err
	}
	sorted, err := topoSort(raws)
	if err != nil {
		return nil, err
	}

	// Build tree structure
	nodeMap := make(map[string]*treeNode, len(sorted))
	for i := range sorted {
		nodeMap[sorted[i].Name] = &treeNode{raw: sorted[i]}
	}
	var roots []*treeNode
	for i := range sorted {
		n := nodeMap[sorted[i].Name]
		if sorted[i].Parent == "" {
			roots = append(roots, n)
		} else {
			parent := nodeMap[sorted[i].Parent]
			parent.children = append(parent.children, n)
		}
	}

	// Build flat slice (DFS pre order)
	flat := make([]routeNode, 0, len(sorted))
	var visit func(*treeNode)
	visit = func(n *treeNode) {
		myIdx := len(flat)
		op, value := parseFilterOp(n.raw)
		flat = append(flat, routeNode{
			name:          n.raw.Name,
			field:         n.raw.Field,
			op:            op,
			value:         value,
			caseSensitive: n.raw.CaseSensitive,
		})
		for _, child := range n.children {
			visit(child)
		}
		flat[myIdx].skip = len(flat)
	}
	for _, root := range roots {
		visit(root)
	}

	names := make(map[string]struct{}, len(flat))
	for _, n := range flat {
		names[n.name] = struct{}{}
	}
	return &Router{nodes: flat, names: names}, nil
}
