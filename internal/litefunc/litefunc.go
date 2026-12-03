// Package litefunc implements config-defined expr functions that are inlined at compile time via AST patching.
package litefunc

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/3vsms/inobi/internal/loader"
	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/builtin"
	"github.com/expr-lang/expr/parser"
	"github.com/goccy/go-yaml"
)

type Environment string

const (
	EnvMatch         Environment = "match"
	EnvExtendedMatch Environment = "extended_match"
	EnvAggregation   Environment = "aggregation"
	EnvProjections   Environment = "projections"
	EnvGroupBy       Environment = "group_by_expr"
	EnvNormalize     Environment = "normalize"
)

var validEnvironments = map[Environment]struct{}{
	EnvMatch:         {},
	EnvExtendedMatch: {},
	EnvAggregation:   {},
	EnvProjections:   {},
	EnvGroupBy:       {},
	EnvNormalize:     {},
}

type funcDef struct {
	Args         []string      `yaml:"args"`
	Environments []Environment `yaml:"environments"`
	Expr         string        `yaml:"expr"`
}

type parsedFunc struct {
	def  funcDef
	body ast.Node
}

type Registry struct {
	funcs map[string]*parsedFunc
}

func Load(dir string) (*Registry, error) {
	files, err := loader.ListYAMLFiles(dir)
	if err != nil {
		return nil, fmt.Errorf("litefunc: %w", err)
	}
	merged := &Registry{funcs: make(map[string]*parsedFunc)}
	for _, file := range files {
		data, err := os.ReadFile(file) //nolint:gosec
		if err != nil {
			return nil, fmt.Errorf("litefunc: %w", err)
		}
		reg, err := LoadBytes(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		for name, pf := range reg.funcs {
			if _, exists := merged.funcs[name]; exists {
				return nil, fmt.Errorf("litefunc: duplicate function %q in %s", name, file)
			}
			merged.funcs[name] = pf
		}
	}
	return merged, nil
}

func LoadBytes(data []byte) (*Registry, error) {
	var raw map[string]*funcDef
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("litefunc: unmarshal: %w", err)
	}
	reg := &Registry{funcs: make(map[string]*parsedFunc, len(raw))}
	for name, def := range raw {
		if err := validateDef(name, def); err != nil {
			return nil, err
		}
		if len(def.Environments) == 0 {
			def.Environments = []Environment{EnvExtendedMatch}
		}
		tree, err := parser.Parse(def.Expr)
		if err != nil {
			return nil, fmt.Errorf("litefunc: %q: parse expr: %w", name, err)
		}
		reg.funcs[name] = &parsedFunc{def: *def, body: tree.Node}
	}
	return reg, nil
}

func validateDef(name string, def *funcDef) error {
	if def == nil {
		return fmt.Errorf("litefunc: %q: definition is empty", name)
	}
	if len(def.Args) == 0 {
		return fmt.Errorf("litefunc: %q: args must not be empty", name)
	}
	if def.Expr == "" {
		return fmt.Errorf("litefunc: %q: expr must not be empty", name)
	}
	for _, env := range def.Environments {
		if _, ok := validEnvironments[env]; !ok {
			return fmt.Errorf("litefunc: %q: invalid environment %q", name, env)
		}
	}
	seen := make(map[string]struct{}, len(def.Args))
	for _, arg := range def.Args {
		if arg == "" {
			return fmt.Errorf("litefunc: %q: arg name must not be empty", name)
		}
		if _, dup := seen[arg]; dup {
			return fmt.Errorf("litefunc: %q: duplicate arg %q", name, arg)
		}
		seen[arg] = struct{}{}
	}
	return nil
}

func (r *Registry) ValidateConflicts(registeredSymbols []string) error {
	if r == nil {
		return nil
	}
	reserved := make(map[string]struct{}, len(builtin.Builtins)+len(registeredSymbols))
	for _, b := range builtin.Builtins {
		reserved[b.Name] = struct{}{}
	}
	for _, name := range registeredSymbols {
		reserved[name] = struct{}{}
	}
	for name := range r.funcs {
		if _, conflict := reserved[name]; conflict {
			return fmt.Errorf("litefunc: %q conflicts with a built-in or registered symbol", name)
		}
	}
	return nil
}

func (r *Registry) Names() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r.funcs))
	for name := range r.funcs {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (r *Registry) Get(name string) *funcDef { //nolint:revive // only used in tests within this package
	if r == nil {
		return nil
	}
	pf := r.funcs[name]
	if pf == nil {
		return nil
	}
	return &pf.def
}

func (r *Registry) Summary() []string {
	if r == nil {
		return nil
	}
	names := r.Names()
	summaries := make([]string, len(names))
	for i, name := range names {
		pf := r.funcs[name]
		summaries[i] = fmt.Sprintf("%s(%s)", name, strings.Join(pf.def.Args, ", "))
	}
	return summaries
}
