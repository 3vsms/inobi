// Package scopeset handles loading and compilation of scope definitions.
package scopeset

import (
	"errors"
	"fmt"

	"github.com/3vsms/inobi/internal/loader"
)

type filterOp int

const (
	opEquals filterOp = iota
	opContains
	opPrefix
	opSuffix
	opWildcard
	opExists
)

// rawScope is the YAML representation of a single scope node.
type rawScope struct {
	Name          string `yaml:"name" validate:"required"`
	Parent        string `yaml:"parent"`
	Field         string `yaml:"field" validate:"required"`
	Equals        string `yaml:"equals,omitempty"`
	Contains      string `yaml:"contains,omitempty"`
	Prefix        string `yaml:"prefix,omitempty"`
	Suffix        string `yaml:"suffix,omitempty"`
	Wildcard      string `yaml:"wildcard,omitempty"`
	Exists        *bool  `yaml:"exists,omitempty"`
	CaseSensitive bool   `yaml:"case_sensitive,omitempty"`
}

type scopeFile struct {
	Scopes []rawScope `yaml:"scopes" validate:"required,min=1,dive"`
}

// Load reads all scope YAML files from dir and returns a compiled Router.
func Load(dir string) (*Router, error) {
	files, err := loader.ListYAMLFiles(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read scopes directory: %w", err)
	}
	var all []rawScope
	for _, file := range files {
		var sf scopeFile
		if err := loader.LoadYAMLFile(file, &sf, true); err != nil {
			return nil, fmt.Errorf("failed to load scope file: %w", err)
		}
		all = append(all, sf.Scopes...)
	}
	return compile(all)
}

func validateRaws(raws []rawScope) error {
	names := make(map[string]struct{}, len(raws))
	for _, s := range raws {
		if _, ok := names[s.Name]; ok {
			return fmt.Errorf("scope %q: duplicate name", s.Name)
		}
		names[s.Name] = struct{}{}

		opCount := 0
		if s.Equals != "" {
			opCount++
		}
		if s.Contains != "" {
			opCount++
		}
		if s.Prefix != "" {
			opCount++
		}
		if s.Suffix != "" {
			opCount++
		}
		if s.Wildcard != "" {
			opCount++
		}
		if s.Exists != nil {
			opCount++
		}
		if opCount == 0 {
			return fmt.Errorf("scope %q: must define exactly one filter operator (equals, contains, prefix, suffix, wildcard, exists)", s.Name)
		}
		if opCount > 1 {
			return fmt.Errorf("scope %q: only one filter operator is allowed", s.Name)
		}
	}
	for _, s := range raws {
		if s.Parent == "" {
			continue
		}
		if s.Parent == s.Name {
			return fmt.Errorf("scope %q: parent cannot reference itself", s.Name)
		}
		if _, ok := names[s.Parent]; !ok {
			return fmt.Errorf("scope %q: unknown parent %q", s.Name, s.Parent)
		}
	}
	return nil
}

// topoSort returns scopes ordered so that parents always precede their children.
// Returns an error if a cycle is detected.
func topoSort(raws []rawScope) ([]rawScope, error) {
	inDegree := make(map[string]int, len(raws))
	childrenOf := make(map[string][]string, len(raws))
	byName := make(map[string]rawScope, len(raws))

	for _, s := range raws {
		byName[s.Name] = s
		if _, ok := inDegree[s.Name]; !ok {
			inDegree[s.Name] = 0
		}
		if s.Parent != "" {
			inDegree[s.Name]++
			childrenOf[s.Parent] = append(childrenOf[s.Parent], s.Name)
		}
	}

	// Seed queue in declaration order so that routing follows scope file ordering.
	queue := make([]string, 0, len(raws))
	for _, s := range raws {
		if inDegree[s.Name] == 0 {
			queue = append(queue, s.Name)
		}
	}

	result := make([]rawScope, 0, len(raws))
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		result = append(result, byName[name])
		for _, child := range childrenOf[name] {
			inDegree[child]--
			if inDegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if len(result) != len(raws) {
		return nil, errors.New("scope routing: cycle detected in parent relationships")
	}
	return result, nil
}

func parseFilterOp(s rawScope) (filterOp, string) {
	switch {
	case s.Equals != "":
		return opEquals, s.Equals
	case s.Contains != "":
		return opContains, s.Contains
	case s.Prefix != "":
		return opPrefix, s.Prefix
	case s.Suffix != "":
		return opSuffix, s.Suffix
	case s.Wildcard != "":
		return opWildcard, s.Wildcard
	default:
		if *s.Exists {
			return opExists, "true"
		}
		return opExists, "false"
	}
}
